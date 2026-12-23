"""DefaultToolkits: which default toolkits a context gets, in what order, and how they are late-bound.

The context is a real ``ModuleContext`` (:class:`World`), the host a real Agno ``Agent`` or ``Team``.
"""

import json
from typing import Any

import pytest
from agno.agent import Agent
from agno.db.in_memory import InMemoryDb
from agno.models.message import Message
from agno.run.agent import RunOutput
from agno.run.base import RunStatus
from agno.session.agent import AgentSession
from agno.team import Team

from digitalkin.community.agno import AguiTools
from digitalkin.community.agno.safe_litellm import SafeLiteLLM
from digitalkin.community.agno.toolkits import (
    ChatHistoryTools,
    DefaultToolkits,
    GraphTools,
    KinsManager,
    KnowledgeTools,
    LoadManager,
    ServicesManager,
    ToolsManager,
    UserProfileTools,
)
from digitalkin.services.knowledge import DefaultKnowledge
from digitalkin.services.setup.default_setup import DefaultSetup
from tests.community.agno.toolkits.toolkit_world import LoadRig, World

pytestmark = [pytest.mark.comp_community]


@pytest.fixture(autouse=True)
def _scratch_cwd(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` writes beside the working directory: keep it out of the repo."""
    monkeypatch.chdir(tmp_path)


class Mission:
    """A module context with or without the optional services ``build`` looks at."""

    @staticmethod
    def context(*, setup: bool = False, user_profile: bool = True, knowledge: bool = False) -> Any:
        """Build the context.

        Args:
            setup: Wire a setup service (borrowed from the servicer in production).
            user_profile: Keep the user-profile service wired.
            knowledge: Wire a knowledge service.

        Returns:
            The ``ModuleContext``.
        """
        context = World().context
        if setup:
            context.setup = DefaultSetup()
        if not user_profile:
            context.user_profile = None  # type: ignore[assignment]
        if knowledge:
            session = context.session
            context.knowledge = DefaultKnowledge(session.mission_id, session.setup_id, session.setup_version_id)
        return context

    @staticmethod
    def services_manager(tools: list[Any]) -> ServicesManager:
        """The ServicesManager of a built tool list.

        Returns:
            The manager.
        """
        return next(tool for tool in tools if isinstance(tool, ServicesManager))


@pytest.mark.contract
class TestBuild:
    """``build`` returns ``[*tools, ChatHistoryTools?, UserProfileTools?, KnowledgeTools?, (three managers)?, LoadManager]``."""

    @pytest.mark.parametrize(
        ("setup", "user_profile", "chat_history", "expected"),
        [
            (False, True, True, [ChatHistoryTools, UserProfileTools, LoadManager]),
            (
                True,
                True,
                True,
                [ChatHistoryTools, UserProfileTools, ToolsManager, ServicesManager, KinsManager, LoadManager],
            ),
            (True, False, True, [ChatHistoryTools, ToolsManager, ServicesManager, KinsManager, LoadManager]),
            (True, True, False, [UserProfileTools, ToolsManager, ServicesManager, KinsManager, LoadManager]),
            (False, False, True, [ChatHistoryTools, LoadManager]),
            (False, False, False, [LoadManager]),
        ],
        ids=["no-setup", "everything", "no-user-profile", "sub-agent", "history-only", "loader-only"],
    )
    def test_each_toolkit_is_added_only_when_its_service_is_wired(
        self, setup: bool, user_profile: bool, chat_history: bool, expected: list[type]
    ) -> None:
        context = Mission.context(setup=setup, user_profile=user_profile)

        tools = DefaultToolkits.build(context, session_id="s1", chat_history=chat_history)

        assert [type(tool) for tool in tools] == expected

    @pytest.mark.parametrize(
        ("setup", "expected"),
        [
            (False, [ChatHistoryTools, UserProfileTools, KnowledgeTools, LoadManager]),
            (
                True,
                [
                    ChatHistoryTools,
                    UserProfileTools,
                    KnowledgeTools,
                    ToolsManager,
                    ServicesManager,
                    KinsManager,
                    LoadManager,
                ],
            ),
        ],
        ids=["no-setup", "everything"],
    )
    def test_a_wired_knowledge_service_adds_its_toolkit_after_the_profile(self, setup: bool, expected: list[type]) -> None:
        tools = DefaultToolkits.build(Mission.context(setup=setup, knowledge=True), session_id="s1")

        assert [type(tool) for tool in tools] == expected

    def test_defaults_are_appended_in_place_and_the_loader_is_bound_to_that_very_list(self) -> None:
        """Dynamically loaded tools must land in the exact list the agent's factory splats."""
        own = object()
        given: list[Any] = [own]

        tools = DefaultToolkits.build(Mission.context(), session_id="s1", tools=given)

        assert tools is given
        assert tools[0] is own
        assert [type(tool) for tool in tools[1:]] == [ChatHistoryTools, UserProfileTools, LoadManager]
        assert tools[-1]._base_tools is given

    def test_two_builds_never_share_a_list(self) -> None:
        context = Mission.context()

        first, second = DefaultToolkits.build(context), DefaultToolkits.build(context)

        assert first is not second
        assert first[-1]._base_tools is first
        assert second[-1]._base_tools is second

    async def test_a_load_through_the_built_loader_lands_in_the_returned_list(self) -> None:
        rig = await LoadRig().populate()
        tools = DefaultToolkits.build(rig.world.context, session_id="s1")

        envelope = json.loads(await tools[-1].run_paused({"action": {"action": "tool", "setup_id": "setups:rag"}}))

        assert envelope["output"]["status"] == "loaded"
        assert [type(tool).__name__ for tool in tools] == [
            "ChatHistoryTools",
            "UserProfileTools",
            "LoadManager",
            "ModuleToolkit",
        ]

    async def test_the_profile_tool_reads_the_contexts_own_profile_service(self) -> None:
        context = Mission.context()
        context.user_profile.add_user_profile({"name": "Ada", "plan": "pro"})

        tools = DefaultToolkits.build(context, session_id="s1")

        assert json.loads(await tools[1].get_user_profile())["output"] == {
            "name": "Ada",
            "plan": "pro",
            "mission_cost": 0.0,
        }

    def test_the_graph_toolkit_is_opt_in_and_sits_before_the_loader(self) -> None:
        context = Mission.context()

        assert GraphTools not in [type(tool) for tool in DefaultToolkits.build(context, session_id="s1")]
        tools = DefaultToolkits.build(context, session_id="s1", graph=True, graph_options={"describe_budget": 123})

        assert [type(tool) for tool in tools] == [ChatHistoryTools, UserProfileTools, GraphTools, LoadManager]
        assert tools[2]._reader.settings.budget == 123


@pytest.mark.contract
class TestBindHost:
    """``bind_host`` late-binds the constructed Agent or Team into the toolkits that need it."""

    @staticmethod
    def _db() -> InMemoryDb:
        db = InMemoryDb()
        for session_id, text in (("s-other", "another mission"), ("s1", "this mission")):
            run = RunOutput(
                run_id=f"run-{session_id}",
                agent_id="agent-1",
                session_id=session_id,
                status=RunStatus.completed,
                messages=[Message(role="user", content=text, id=f"m-{session_id}", created_at=1)],
            )
            db.upsert_session(AgentSession(session_id=session_id, runs=[run]))
        return db

    async def test_the_history_tools_read_the_given_session_through_the_bound_agent(self) -> None:
        tools = DefaultToolkits.build(Mission.context(), session_id="s1")
        agent = Agent(
            id="agent-1",
            db=self._db(),
            tools=AguiTools.make_tools_factory(tools),
            cache_callables=False,
            telemetry=False,
        )
        before = json.loads(await tools[0].outline_chat_history())

        DefaultToolkits.bind_host(tools, agent)

        after = json.loads(await tools[0].outline_chat_history())
        assert before["error"] == "chat history is not available"
        assert [(row["id"], row["preview"]) for row in after["output"]["messages"]] == [("m-s1", "this mission")]

    def test_a_factory_host_keeps_the_loader_on_the_list_the_factory_closes_over(self) -> None:
        tools = DefaultToolkits.build(Mission.context())
        factory = AguiTools.make_tools_factory(tools)
        agent = Agent(tools=factory, cache_callables=False, telemetry=False)

        DefaultToolkits.bind_host(factory, agent)

        assert tools[-1]._base_tools is tools
        assert tools[0].host is agent

    @pytest.mark.parametrize("host_type", [Agent, Team], ids=["agent", "team"])
    def test_a_plain_list_host_rebinds_the_loader_to_the_hosts_own_copy(self, host_type: type) -> None:
        """Agent copies a plain list; a load must land in the list its runs read."""
        tools = DefaultToolkits.build(Mission.context(), chat_history=False)
        host = (
            Agent(tools=tools, telemetry=False)
            if host_type is Agent
            else Team(members=[], tools=tools, telemetry=False)
        )
        assert host.tools is not tools

        DefaultToolkits.bind_host(tools, host)

        assert tools[-1]._base_tools is host.tools

    def test_binding_the_team_after_the_head_agent_retargets_the_history(self) -> None:
        tools = DefaultToolkits.build(Mission.context())
        factory = AguiTools.make_tools_factory(tools)
        head = Agent(tools=factory, cache_callables=False, telemetry=False)
        team = Team(members=[head], tools=factory, cache_callables=False, telemetry=False)

        DefaultToolkits.bind_host(tools, head)
        DefaultToolkits.bind_host(tools, team)

        assert tools[0].host is team
        assert tools[-1]._base_tools is tools

    @pytest.mark.edge_case
    def test_a_host_that_is_not_an_agent_or_team_binds_the_history_only(self) -> None:
        tools = DefaultToolkits.build(Mission.context(setup=True))
        host = object()

        DefaultToolkits.bind_host(tools, host)
        DefaultToolkits.bind_host(None, Agent(telemetry=False))

        assert tools[0].host is host
        assert tools[-1]._base_tools is tools
        assert Mission.services_manager(tools)._ctx_data.writer is None


@pytest.mark.contract
class TestServicesWriter:
    """``bind_host`` hands the host's model to ``services_manager`` as the ``generate`` writer (DEV-938)."""

    @pytest.mark.parametrize("through_factory", [False, True], ids=["list", "factory"])
    def test_the_agent_model_becomes_a_separate_writer_that_never_compacts(self, through_factory: bool) -> None:
        tools = DefaultToolkits.build(Mission.context(setup=True), chat_history=False)
        model = SafeLiteLLM(id="agent-model", compactor=object())  # type: ignore[arg-type]
        given: Any = AguiTools.make_tools_factory(tools) if through_factory else tools

        DefaultToolkits.bind_host(given, Agent(model=model, tools=given, cache_callables=False, telemetry=False))

        writer = Mission.services_manager(tools)._ctx_data.writer
        assert isinstance(writer, SafeLiteLLM)
        assert writer.id == "agent-model"
        assert writer is not model
        assert writer.compactor is None
        assert model.compactor is not None, "the agent's own model keeps compacting"

    def test_a_team_hands_its_own_model_not_a_members(self) -> None:
        tools = DefaultToolkits.build(Mission.context(setup=True), chat_history=False)
        member = Agent(model=SafeLiteLLM(id="member-model"), telemetry=False)

        DefaultToolkits.bind_host(tools, Team(members=[member], model=SafeLiteLLM(id="team-model"), telemetry=False))

        writer = Mission.services_manager(tools)._ctx_data.writer
        assert writer is not None
        assert writer.id == "team-model"

    @pytest.mark.parametrize("host_type", [Agent, Team], ids=["agent", "team"])
    def test_a_host_without_a_model_leaves_no_writer(self, host_type: type) -> None:
        tools = DefaultToolkits.build(Mission.context(setup=True), chat_history=False)
        host = Agent(tools=tools, telemetry=False) if host_type is Agent else Team(members=[], telemetry=False)

        DefaultToolkits.bind_host(tools, host)

        assert Mission.services_manager(tools)._ctx_data.writer is None

    def test_without_a_services_manager_binding_a_model_is_a_no_op(self) -> None:
        tools = DefaultToolkits.build(Mission.context(setup=False))

        DefaultToolkits.bind_host(tools, Agent(model=SafeLiteLLM(id="agent-model"), tools=tools, telemetry=False))

        assert [type(tool) for tool in tools] == [ChatHistoryTools, UserProfileTools, LoadManager]
