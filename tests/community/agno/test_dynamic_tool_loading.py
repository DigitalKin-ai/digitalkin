"""Dynamic tool loading through the HITL runner: discover, load, call, in one turn.

``load_manager`` is an external-execution tool: Agno pauses on it, ``AgnoHitlRunner`` runs the load
in-process and continues the run. The loader, the context, the registry, the storage and the
``ModuleToolkit`` a load appends are real (:class:`LoadRig`); only the remote tool module and the
LLM are scripted. The load itself is covered in ``toolkits/test_load_manager.py``.
"""

import json
from types import SimpleNamespace
from typing import Any, ClassVar
from unittest.mock import AsyncMock

import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

from agno.agent import Agent
from agno.models.base import Model
from agno.models.response import ModelResponse, ToolExecution
from agno.run.agent import RunOutput
from agno.run.requirement import RunRequirement
from agno.run.team import TeamRunOutput
from agno.team import Team
from agno.tools import Toolkit
from agno.tools.function import Function

from digitalkin.community.agno import agno_adapter
from digitalkin.community.agno.agui_tools import AguiTools
from digitalkin.community.agno.hitl import AgnoHitlRunner
from digitalkin.community.agno.models import PauseInfo
from digitalkin.community.agno.toolkits import DkToolkit, LoadManager
from digitalkin.models.events import AgentRunEvent, RunErrorCode, ToolCallStartedEvent
from tests.community.agno.toolkits.toolkit_world import LoadRig

pytestmark = [pytest.mark.comp_community]

LOAD_RAG = {"action": {"action": "tool", "setup_id": "setups:rag"}}
RAG_FUNCTIONS = ["document_search__read_document", "document_search__search_documents"]


@pytest.fixture(autouse=True)
def _scratch_cwd(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` writes beside the working directory: keep it out of the repo."""
    monkeypatch.chdir(tmp_path)


class Paused:
    """Paused-run pieces as real Agno builds them."""

    @staticmethod
    def tool(name: str, args: dict[str, Any] | None, *, result: str | None = None, tid: str = "tc1") -> ToolExecution:
        """A paused external tool call.

        Returns:
            The ``ToolExecution``.
        """
        return ToolExecution(
            tool_call_id=tid, tool_name=name, tool_args=args, external_execution_required=True, result=result
        )

    @staticmethod
    def run(*tools: ToolExecution, member: str | None = None) -> SimpleNamespace:
        """A paused run output carrying the requirement Agno emits beside each external tool.

        Returns:
            The run output stand-in (``tools`` + ``requirements``).
        """
        requirements = [RunRequirement(tool_execution=tool) for tool in tools]
        for requirement in requirements:
            requirement.member_agent_id = member
        return SimpleNamespace(tools=list(tools), requirements=requirements)

    @staticmethod
    async def stream(*items: Any) -> Any:
        """An Agno event stream of the given items.

        Yields:
            Each item.
        """
        for item in items:
            yield item


class ToolsManagerStub(DkToolkit):
    """A labelled always-present manager: the tool the model already has before any load."""

    def __init__(self) -> None:
        """Register the one function."""
        super().__init__(name="tools_manager", tools=[self.tools_manager], display_name="Tools")

    async def tools_manager(self, action: str) -> str:
        """Administer tool setups.

        Args:
            action: The action to run.

        Returns:
            The result.
        """
        return f"found setups:rag for {action}"


class ScriptedModel(Model):
    """Emits a preset tool-call sequence and records the function list each model call was handed.

    Only a real Agno run builds the model's function map, and that map decides whether a tool call
    resolves or comes back as "the requested tool does not exist".
    """

    def __init__(self, script: list[dict[str, Any]], seen: list[list[str]], **kwargs: Any) -> None:
        """Record the call script and the list each model call appends its tool names to."""
        kwargs.setdefault("id", "scripted")
        super().__init__(**kwargs)
        self._script = script
        self._seen = seen
        self._turn = 0

    def invoke(self, *args: Any, **kwargs: Any) -> Any:
        """Unused: only the async streaming path is exercised."""
        raise NotImplementedError

    async def ainvoke(self, *args: Any, **kwargs: Any) -> Any:
        """Unused: only the async streaming path is exercised."""
        raise NotImplementedError

    def invoke_stream(self, *args: Any, **kwargs: Any) -> Any:
        """Unused: only the async streaming path is exercised."""
        raise NotImplementedError

    def _parse_provider_response(self, response: Any, **kwargs: Any) -> Any:
        """Unused: only the async streaming path is exercised."""
        raise NotImplementedError

    async def ainvoke_stream(self, *args: Any, **kwargs: Any) -> Any:
        """Yield the next scripted step as a parsed delta.

        Yields:
            The scripted tool call, or a closing text response once the script is exhausted.
        """
        turn = self._turn
        self._turn = turn + 1
        yield self._parse_provider_response_delta({
            "step": self._script[turn] if turn < len(self._script) else None,
            "turn": turn,
        })

    def _parse_provider_response_delta(self, response: Any) -> ModelResponse:
        """Turn a scripted step into a tool-call delta, or finish the run.

        Returns:
            The model response of this step.
        """
        step, turn = response["step"], response["turn"]
        if step is None:
            return ModelResponse(content="done")
        return ModelResponse(
            tool_calls=[
                {
                    "id": f"tc{turn}",
                    "type": "function",
                    "function": {"name": step["name"], "arguments": json.dumps(step["args"])},
                }
            ]
        )

    async def aresponse_stream(self, messages: Any, tools: Any = None, **kwargs: Any) -> Any:
        """Record the function map for this call, then delegate to the real implementation.

        Yields:
            Whatever the real ``aresponse_stream`` yields.
        """
        self._seen.append(sorted(tool.name for tool in (tools or []) if isinstance(tool, Function)))
        async for response in super().aresponse_stream(messages, tools=tools, **kwargs):
            yield response


class Turn:
    """One real Agno run driven by the runner: a scripted model over a manager and a bound loader."""

    DISCOVER_LOAD_USE: ClassVar[list[dict[str, Any]]] = [
        {"name": "tools_manager", "args": {"action": "search"}},
        {"name": "load_manager", "args": LOAD_RAG},
        {"name": "document_search__search_documents", "args": {"query": "invoices", "limit": 2}},
    ]

    def __init__(self, rig: LoadRig, script: list[dict[str, Any]], *, team: bool) -> None:
        """Build the host around the rig's loader, on a tools factory as a module does."""
        self.rig = rig
        self.seen: list[list[str]] = []
        self.sent: list[Any] = []
        rig.base_tools[:0] = [ToolsManagerStub(), rig.loader]
        self.factory = AguiTools.make_tools_factory(rig.base_tools)
        model = ScriptedModel(script=script, seen=self.seen)
        self.host: Agent | Team = (
            Team(
                name="team",
                model=model,
                members=[Agent(name="member", model=ScriptedModel(script=[], seen=[]), telemetry=False)],
                tools=self.factory,
                cache_callables=False,
                telemetry=False,
            )
            if team
            else Agent(name="agent", model=model, tools=self.factory, cache_callables=False, telemetry=False)
        )
        self.store = SimpleNamespace(save=AsyncMock(), load=AsyncMock(return_value=None), delete=AsyncMock())
        self.runner = AgnoHitlRunner(agent=self.host, store=self.store)

    async def _send(self, event: Any) -> None:
        self.sent.append(event)

    async def drive(self) -> PauseInfo | None:
        """Run the host through the runner's drive loop.

        Returns:
            What ``_drive`` returns: a ``PauseInfo`` on a frontend pause, ``None`` on completion.
        """
        return await self.runner._drive(
            stream=self.host.arun(
                "go", stream=True, stream_events=True, yield_run_output=True, dependencies={"agui_tools": []}
            ),
            send=self._send,
            thread_id="t1",
            run_output_cls=TeamRunOutput if isinstance(self.host, Team) else RunOutput,
            agui_tools=[],
        )


@pytest.mark.contract
class TestPausedToolHandling:
    """``_load_paused_tools`` runs the loader's own calls and resolves the requirement Agno gates on."""

    async def test_a_load_call_is_run_and_both_the_tool_and_its_requirement_carry_the_result(self) -> None:
        """``acontinue_run`` gates on ``RunRequirement.is_resolved()``, not on ``tools[].result``."""
        rig = await LoadRig().populate()
        runner = AgnoHitlRunner(agent=SimpleNamespace(), store=SimpleNamespace(), tool_loader=rig.loader)
        paused = Paused.run(Paused.tool("load_manager", LOAD_RAG))

        assert await runner._load_paused_tools(paused) == [paused.tools[0]]

        result = paused.tools[0].result
        assert json.loads(result)["output"]["status"] == "loaded"
        assert paused.requirements[0].is_resolved() is True
        assert paused.requirements[0].external_execution_result == result
        assert rig.loaded_setups() == ["setups:rag"]
        assert runner._pending_external(paused) is False

    async def test_only_the_loaders_pending_calls_are_run_among_others(self) -> None:
        rig = await LoadRig().populate()
        runner = AgnoHitlRunner(agent=SimpleNamespace(), store=SimpleNamespace(), tool_loader=rig.loader)
        paused = Paused.run(
            Paused.tool("frontend_tool", {"action": {"action": "tool", "setup_id": "setups:crm"}}, tid="tc0"),
            Paused.tool(
                "load_manager", {"action": {"action": "tool", "setup_id": "setups:crm"}}, result="{}", tid="tc1"
            ),
            Paused.tool("load_manager", LOAD_RAG, tid="tc2"),
        )

        assert await runner._load_paused_tools(paused) == [paused.tools[2]]

        assert [tool.result is None for tool in paused.tools] == [True, False, False]
        assert paused.tools[1].result == "{}", "a call that already has its result is not run again"
        assert [requirement.is_resolved() for requirement in paused.requirements] == [False, False, True]
        assert rig.loaded_setups() == ["setups:rag"]
        assert runner._pending_external(paused) is True, "the frontend tool still waits on the front"

    async def test_a_pause_on_frontend_tools_only_loads_nothing(self) -> None:
        rig = await LoadRig().populate()
        runner = AgnoHitlRunner(agent=SimpleNamespace(), store=SimpleNamespace(), tool_loader=rig.loader)
        paused = Paused.run(Paused.tool("frontend_tool", LOAD_RAG))

        assert await runner._load_paused_tools(paused) == []

        assert paused.tools[0].result is None
        assert paused.requirements[0].is_resolved() is False
        assert rig.base_tools == []

    async def test_without_a_loader_a_load_call_stays_pending(self) -> None:
        runner = AgnoHitlRunner(agent=SimpleNamespace(), store=SimpleNamespace())
        paused = Paused.run(Paused.tool("load_manager", LOAD_RAG))

        assert await runner._load_paused_tools(paused) == []
        assert runner._pending_external(paused) is True

    def test_an_unresolved_member_requirement_keeps_the_run_pending(self) -> None:
        runner = AgnoHitlRunner(agent=SimpleNamespace(), store=SimpleNamespace())
        member_call = Paused.run(Paused.tool("frontend_tool", {}, result="host side is done"), member="member-1")

        assert runner._pending_external(member_call) is True
        member_call.requirements[0].set_external_execution_result("done")
        assert runner._pending_external(member_call) is False

    async def test_a_team_members_load_call_runs_with_that_members_own_loader(self) -> None:
        head, member_rig = await LoadRig().populate(), await LoadRig().populate()
        member = Agent(name="member", id="member-1", tools=[member_rig.loader], telemetry=False)
        member_rig.loader.bind_to(member)
        team = Team(name="team", members=[member], tools=[head.loader], telemetry=False)
        runner = AgnoHitlRunner(agent=team, store=SimpleNamespace())
        paused = Paused.run(Paused.tool("load_manager", LOAD_RAG), member="member-1")
        paused.tools = []

        assert await runner._load_paused_tools(paused) == [paused.requirements[0].tool_execution]

        assert paused.requirements[0].is_resolved() is True
        assert head.loaded_setups() == []
        assert [type(tool).__name__ for tool in member.tools or []] == ["LoadManager", "ModuleToolkit"]


class _SilentAdapter:
    """Reports a pause and passes no events through, so ``_drive`` is driven by run outputs alone."""

    is_paused = True

    def set_toolkits(self, toolkits: dict[str, Any]) -> None:
        """Keep the toolkits the runner hands over."""
        self.toolkits = toolkits

    def to_digitalkin_events(self, _event: Any) -> list[Any]:
        """Convert nothing.

        Returns:
            No event.
        """
        return []

    def flush(self) -> list[Any]:
        """Flush nothing.

        Returns:
            No event.
        """
        return []

    def settle_paused(self, _tools: list[Any]) -> list[Any]:
        """Settle nothing.

        Returns:
            No event.
        """
        return []

    def resume(self) -> None:
        """Nothing to resume."""


class _RunOutputStub:
    """Minimal RunOutput: pause state, tools, requirements, messages, to_dict.

    ``requirements`` is not decoration: Agno gates ``acontinue_run`` on
    ``RunRequirement.is_resolved()``, not on ``tools[].result``.
    """

    def __init__(self, tools: list[ToolExecution], *, is_paused: bool) -> None:
        self.tools = tools
        self.requirements = [RunRequirement(tool_execution=tool) for tool in tools]
        self.is_paused = is_paused
        self.messages: list[Any] = []

    def to_dict(self) -> dict[str, Any]:
        """Serialize nothing.

        Returns:
            An empty dict.
        """
        return {}


@pytest.mark.unit
class TestDriveLoop:
    """The ``_drive`` decisions on scripted run outputs: continue on a load, persist a frontend pause, give up."""

    @pytest.fixture(autouse=True)
    def _silent_adapter(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(agno_adapter, "AgnoStreamAdapter", _SilentAdapter)

    async def test_a_load_pause_continues_with_a_cleared_tools_cache_and_saves_nothing(self) -> None:
        """Agno caches a tools factory's output: a stale cache would hide the freshly loaded toolkit."""
        rig = await LoadRig().populate()
        continued: list[dict[str, Any]] = []

        def continue_run(**kwargs: Any) -> Any:
            continued.append({"loaded_before": rig.loaded_setups(), "cache": dict(agent._callable_tools_cache)})
            return Paused.stream(_RunOutputStub([], is_paused=False))

        agent = SimpleNamespace(acontinue_run=continue_run, _callable_tools_cache={"k": ["stale"]})
        store = SimpleNamespace(save=AsyncMock())
        runner = AgnoHitlRunner(agent=agent, store=store, tool_loader=rig.loader)
        paused = _RunOutputStub([Paused.tool("load_manager", LOAD_RAG)], is_paused=True)

        result = await runner._drive(
            stream=Paused.stream(paused), send=AsyncMock(), thread_id="t1", run_output_cls=_RunOutputStub, agui_tools=[]
        )

        assert result is None
        assert continued == [{"loaded_before": ["setups:rag"], "cache": {}}]
        assert json.loads(paused.tools[0].result)["output"]["status"] == "loaded"
        assert paused.requirements[0].is_resolved() is True
        store.save.assert_not_called()

    @pytest.mark.parametrize("with_load", [False, True], ids=["frontend-only", "frontend-beside-a-load"])
    async def test_a_pause_the_front_must_answer_is_persisted_not_continued(self, with_load: bool) -> None:
        rig = await LoadRig().populate()
        info = PauseInfo(thread_id="t1", run_id="r1", pending_tool_call_ids=["tc9"])
        store = SimpleNamespace(save=AsyncMock(return_value=info))
        agent = SimpleNamespace(acontinue_run=AsyncMock(side_effect=AssertionError("must not continue")))
        runner = AgnoHitlRunner(agent=agent, store=store, tool_loader=rig.loader)
        tools = [Paused.tool("frontend_tool", {}, tid="tc9")]
        if with_load:
            tools.insert(0, Paused.tool("load_manager", LOAD_RAG, tid="tc1"))
        paused = _RunOutputStub(tools, is_paused=True)

        result = await runner._drive(
            stream=Paused.stream(paused), send=AsyncMock(), thread_id="t1", run_output_cls=_RunOutputStub, agui_tools=[]
        )

        assert result is info
        store.save.assert_awaited_once()
        assert rig.loaded_setups() == (["setups:rag"] if with_load else [])
        assert paused.tools[-1].result is None

    async def test_a_model_loading_forever_ends_on_one_run_error(self) -> None:
        rig = await LoadRig().populate()
        outputs: list[_RunOutputStub] = []

        def next_paused(**_: Any) -> Any:
            outputs.append(
                _RunOutputStub([Paused.tool("load_manager", LOAD_RAG, tid=f"tc{len(outputs)}")], is_paused=True)
            )
            return Paused.stream(outputs[-1])

        store = SimpleNamespace(save=AsyncMock())
        runner = AgnoHitlRunner(agent=SimpleNamespace(acontinue_run=next_paused), store=store, tool_loader=rig.loader)
        send = AsyncMock()

        result = await runner._drive(
            stream=next_paused(), send=send, thread_id="t1", run_output_cls=_RunOutputStub, agui_tools=[]
        )

        assert result is None
        store.save.assert_not_called()
        errors = [call.args[0] for call in send.await_args_list if call.args[0].event == AgentRunEvent.RUN_ERROR]
        assert [error.error_type for error in errors] == [RunErrorCode.AUTO_CONTINUE_LIMIT]
        assert AgnoHitlRunner.MAX_AUTO_CONTINUES == 100
        assert sum(output.tools[0].result is not None for output in outputs) == 100
        assert rig.loaded_setups() == ["setups:rag"], "a repeated load never duplicates the toolkit"


@pytest.mark.unit
class TestRunnerFindsItsLoader:
    """The runner locates the LoadManager in ``agent.tools`` unless one is passed explicitly."""

    def test_the_first_loader_of_a_list_or_a_factory_is_used(self) -> None:
        loader, later = LoadManager(), LoadManager()
        tools = [ToolsManagerStub(), loader, later]

        assert AgnoHitlRunner(agent=SimpleNamespace(tools=tools), store=SimpleNamespace())._tool_loader is loader
        assert (
            AgnoHitlRunner(
                agent=SimpleNamespace(tools=AguiTools.make_tools_factory(tools)), store=SimpleNamespace()
            )._tool_loader
            is loader
        )

    def test_an_explicit_loader_wins_and_no_tools_means_no_loader(self) -> None:
        explicit = LoadManager()

        assert (
            AgnoHitlRunner(
                agent=SimpleNamespace(tools=[LoadManager()]), store=SimpleNamespace(), tool_loader=explicit
            )._tool_loader
            is explicit
        )
        assert AgnoHitlRunner(agent=SimpleNamespace(), store=SimpleNamespace())._tool_loader is None
        assert (
            AgnoHitlRunner(agent=SimpleNamespace(tools=[ToolsManagerStub()]), store=SimpleNamespace())._tool_loader
            is None
        )


@pytest.mark.regression
class TestDiscoverLoadUseInOneTurn:
    """A real Agno run: the tool loaded mid-turn is callable on the continue, beside what the model had."""

    @pytest.mark.parametrize("team", [False, True], ids=["agent", "team"])
    async def test_the_loaded_tool_is_called_in_the_same_turn_and_nothing_is_dropped(self, team: bool) -> None:
        """The continue keeps the tools the model had and gains the loaded one.

        A Team's ``acontinue_run`` never resolves a tools factory: without the runner's own
        resolution every call of the continue fails, not just the freshly loaded one.
        """
        turn = Turn(await LoadRig().populate(), Turn.DISCOVER_LOAD_USE, team=team)

        result = await turn.drive()

        assert result is None
        assert len(turn.seen) == 2, f"expected a pre-load and a post-load model call, got {turn.seen}"
        before, after = ({name for name in names if "delegate" not in name} for names in turn.seen)
        assert before == {"tools_manager", "load_manager"}
        assert after == {"tools_manager", "load_manager", *RAG_FUNCTIONS}
        assert [call["input"] for call in turn.rig.remote.calls] == [
            {"root": {"query": "invoices", "limit": 2, "protocol": "search_documents"}}
        ], "the loaded tool really ran, on its own setup"
        assert turn.rig.remote.calls[0]["setup_id"] == "setups:rag"
        assert await turn.rig.persisted() == ["setups:rag"]
        assert turn.host.tools is turn.factory, "the factory must survive so the next turn merges its frontend tools"
        turn.store.save.assert_not_called()

    async def test_a_flattened_load_call_from_the_model_loads_too(self) -> None:
        script = [
            {"name": "load_manager", "args": {"action": "tool", "setup_id": "setups:crm"}},
            {"name": "crm__search_documents", "args": {"query": "acme"}},
        ]
        turn = Turn(await LoadRig().populate(), script, team=False)

        await turn.drive()

        assert turn.rig.loaded_setups() == ["setups:crm"]
        assert [(call["setup_id"], call["port"]) for call in turn.rig.remote.calls] == [("setups:crm", 50071)]

    async def test_a_refused_load_continues_the_run_with_the_error_and_no_new_tool(self) -> None:
        script = [{"name": "load_manager", "args": {"action": {"action": "tool", "setup_id": "setups:notes"}}}]
        turn = Turn(await LoadRig().populate(), script, team=False)

        result = await turn.drive()

        assert result is None
        assert turn.seen == [["load_manager", "tools_manager"], ["load_manager", "tools_manager"]]
        assert turn.rig.loaded_setups() == []
        assert await turn.rig.persisted() == []


@pytest.mark.contract
class TestToolLabels:
    """The runner hands the adapter the live toolkits, so every call carries its labels."""

    async def test_calls_before_and_after_a_load_carry_their_toolkits_labels(self) -> None:
        turn = Turn(await LoadRig().populate(), Turn.DISCOVER_LOAD_USE, team=False)

        await turn.drive()

        labels = {
            event.tool.tool_name: (event.tool.tool_display_name, event.tool.function_display_name)
            for event in turn.sent
            if isinstance(event, ToolCallStartedEvent) and event.tool is not None
        }
        assert labels == {
            "tools_manager": ("Tools", None),
            "load_manager": ("Load Manager", "Load tool"),
            "document_search__search_documents": ("Document search", "Search documents"),
        }

    def test_the_toolkit_map_indexes_every_function_of_each_dk_toolkit_only(self) -> None:
        manager, loader = ToolsManagerStub(), LoadManager()
        plain = Toolkit(name="plain", tools=[lambda: "x"])
        runner = AgnoHitlRunner(
            agent=SimpleNamespace(tools=lambda _deps: [plain, manager, "not-a-toolkit", loader]),
            store=SimpleNamespace(),
        )

        assert runner._toolkit_map() == {"tools_manager": manager, "load_manager": loader}

    async def test_the_toolkit_map_gains_the_functions_of_a_loaded_toolkit(self) -> None:
        rig = await LoadRig().populate()
        runner = AgnoHitlRunner(agent=SimpleNamespace(tools=rig.base_tools), store=SimpleNamespace())
        rig.base_tools.append(rig.loader)
        assert list(runner._toolkit_map()) == ["load_manager"]

        await rig.load("setups:rag")

        assert sorted(runner._toolkit_map()) == [*RAG_FUNCTIONS, "load_manager"]
        assert runner._toolkit_map()["document_search__read_document"] is rig.base_tools[-1]

    @pytest.mark.edge_case
    def test_labels_fall_back_when_there_are_no_tools_or_the_factory_needs_a_run_context(self) -> None:
        """Labels are cosmetic: a custom factory that rejects ``None`` must not fail the run."""

        def factory(run_context: Any) -> list[Any]:
            return run_context.dependencies["tools"]

        assert AgnoHitlRunner(agent=SimpleNamespace(), store=SimpleNamespace())._toolkit_map() == {}
        assert (
            AgnoHitlRunner(
                agent=SimpleNamespace(tools=factory), store=SimpleNamespace(), tool_loader=LoadManager()
            )._toolkit_map()
            == {}
        )
