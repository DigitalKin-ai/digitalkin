"""Tests for ConnectionToolkit and ``load_manager(action="connection")``.

What matters: the function names an agent sees (sanitized, prefixed, bounded, never colliding), that each
function calls exactly the allowed tool of exactly its connection, and that every outcome — a refusal, a
tool's own error, an unreachable service — comes back as an envelope the agent can read, never an exception.
"""

import json
import re
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from digitalkin.community.agno.toolkits.connection import ConnectionToolkit, FunctionName
from digitalkin.community.agno.toolkits.registry.loader.action import (
    LoadActionCtx,
    LoadConnectionAction,
    UnloadConnectionAction,
)
from digitalkin.models.services.knowledge import ConnectionTool, ConnectionToolOutput, ConnectionToolset
from digitalkin.services.knowledge.exceptions import ConnectionToolError, KnowledgeServiceError

pytestmark = [pytest.mark.comp_community, pytest.mark.unit]

NAME = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def toolset(connection_id: str, provider: str, names: list[str], **tool_fields: Any) -> ConnectionToolset:
    return ConnectionToolset(
        connection_id=connection_id,
        provider=provider,
        title=provider.removesuffix("_mcp").title(),
        instructions="Use team keys.",
        tools=[
            ConnectionTool(
                name=name,
                description=f"{name} tool",
                input_schema=tool_fields.get("schema", {"type": "object", "properties": {"q": {"type": "string"}}}),
            )
            for name in names
        ],
    )


def knowledge(answer: Any = None, output: Any = None) -> SimpleNamespace:
    """A knowledge strategy whose ``get_connection_tools`` answers (or raises) ``answer``."""
    get = AsyncMock(side_effect=answer) if isinstance(answer, BaseException) else AsyncMock(return_value=answer)
    call = AsyncMock(side_effect=output) if isinstance(output, BaseException) else AsyncMock(return_value=output)
    return SimpleNamespace(get_connection_tools=get, call_connection_tool=call)


def _ctx(
    strategy: SimpleNamespace, base_tools: list[Any] | None = None, shared_providers: frozenset[str] = frozenset()
) -> LoadActionCtx:
    return LoadActionCtx(
        context=SimpleNamespace(  # type: ignore[arg-type]
            knowledge=strategy,
            persist_loaded_connection=AsyncMock(return_value=True),
            forget_loaded_connection=AsyncMock(),
        ),
        base_tools=[] if base_tools is None else base_tools,
        notify=AsyncMock(),
        shared_providers=shared_providers,
    )


def _function(toolkit: ConnectionToolkit, name: str) -> Any:
    return toolkit.async_functions[name]


class TestFunctionName:
    def test_function_names_are_sanitized_prefixed_and_bounded(self) -> None:
        taken: set[str] = set()

        assert FunctionName.for_tool("linear_mcp", "get-issue", taken) == "linear_mcp__get-issue"
        assert FunctionName.for_tool("linear_mcp", "a.b c", taken) == "linear_mcp__a_b_c"
        long = FunctionName.for_tool("linear_mcp", "x" * 80, taken)
        assert len(long) == 64
        assert re.fullmatch(r"[A-Za-z0-9_-]{57}_[0-9a-f]{6}", long)

    def test_a_name_is_reserved_once_given(self) -> None:
        taken: set[str] = set()
        first = FunctionName.for_tool("notion", "search", taken, connection_id="c1")
        second = FunctionName.for_tool("notion", "search", taken, connection_id="c2")

        assert first == "notion__search"
        assert second != first
        assert NAME.match(second)
        assert taken == {first, second}

    def test_a_collision_is_stable_for_the_same_connection(self) -> None:
        names = [FunctionName.for_tool("notion", "search", {"notion__search"}, connection_id="c2") for _ in range(2)]
        assert names[0] == names[1]

    def test_two_long_names_sharing_a_prefix_do_not_collide(self) -> None:
        taken: set[str] = set()
        a = FunctionName.for_tool("linear_mcp", "x" * 70 + "a", taken)
        b = FunctionName.for_tool("linear_mcp", "x" * 70 + "b", taken)
        assert a != b

    def test_a_shared_provider_names_each_connection_whatever_the_order(self) -> None:
        """Two connections of one provider: each keeps its names from turn to turn, whichever is restored first."""
        orders = []
        for ids in (["c1", "c2"], ["c2", "c1"]):
            taken: set[str] = set()
            orders.append({cid: FunctionName.for_tool("notion", "search", taken, cid, shared=True) for cid in ids})

        assert orders[0] == orders[1]
        assert "notion__search" not in orders[0].values()
        assert all(NAME.match(name) for name in orders[0].values())


class TestConnectionToolkit:
    def test_two_connections_exposing_the_same_tool_get_distinct_names(self) -> None:
        taken: set[str] = set()
        first = ConnectionToolkit(toolset("c1", "notion", ["search"]), knowledge(), taken).function_names
        second = ConnectionToolkit(toolset("c2", "notion", ["search"]), knowledge(), taken).function_names

        assert first == ["notion__search"]
        assert second[0] != "notion__search"

    def test_each_function_carries_the_tool_s_schema_and_description(self) -> None:
        toolkit = ConnectionToolkit(toolset("c1", "linear_mcp", ["list_issues"]), knowledge(), set())
        function = _function(toolkit, "linear_mcp__list_issues")

        assert function.parameters == {"type": "object", "properties": {"q": {"type": "string"}}}
        assert "list_issues tool" in function.description
        assert toolkit.display_name == "Linear"

    def test_refs_in_a_schema_are_inlined(self) -> None:
        schema = {
            "type": "object",
            "properties": {"team": {"$ref": "#/$defs/Team"}},
            "$defs": {"Team": {"type": "string"}},
        }
        toolkit = ConnectionToolkit(toolset("c1", "linear_mcp", ["list_issues"], schema=schema), knowledge(), set())

        assert _function(toolkit, "linear_mcp__list_issues").parameters["properties"]["team"] == {"type": "string"}

    def test_a_recursive_ref_is_inlined_with_its_cycle_cut(self) -> None:
        schema = {
            "type": "object",
            "properties": {"node": {"$ref": "#/$defs/Node"}},
            "$defs": {"Node": {"$ref": "#/$defs/Node"}},
        }
        toolkit = ConnectionToolkit(toolset("c1", "linear_mcp", ["walk"], schema=schema), knowledge(), set())

        assert _function(toolkit, "linear_mcp__walk").parameters == {"type": "object", "properties": {"node": {}}}

    @pytest.mark.parametrize("defs", [None, [], {}], ids=["null", "list", "missing"])
    def test_a_schema_that_cannot_be_inlined_is_kept_as_sent(self, defs: Any) -> None:
        # Any MCP server can send one: the server checks its arguments, so an un-inlined schema costs
        # the model some guessing, whereas a crash would cost the whole connection.
        schema = {"type": "object", "properties": {"x": {"$ref": "#/$defs/Missing"}}, "$defs": defs}
        toolkit = ConnectionToolkit(toolset("c1", "linear_mcp", ["walk"], schema=schema), knowledge(), set())

        assert _function(toolkit, "linear_mcp__walk").parameters == schema

    def test_an_object_schema_without_properties_gets_them(self) -> None:
        toolkit = ConnectionToolkit(
            toolset("c1", "context7", ["resolve"], schema={"type": "object"}), knowledge(), set()
        )

        assert _function(toolkit, "context7__resolve").parameters == {"type": "object", "properties": {}}

    def test_a_long_description_is_cut_to_what_model_apis_accept(self) -> None:
        tools = toolset("c1", "context7", ["resolve"])
        tools.tools[0].description = "d" * 4096
        toolkit = ConnectionToolkit(tools, knowledge(), set())

        assert len(_function(toolkit, "context7__resolve").description) == 1024

    def test_an_empty_schema_still_reads_as_an_object(self) -> None:
        toolkit = ConnectionToolkit(toolset("c1", "context7", ["resolve"], schema={}), knowledge(), set())

        assert _function(toolkit, "context7__resolve").parameters == {"type": "object", "properties": {}}

    async def test_a_called_function_returns_the_tool_text(self) -> None:
        strategy = knowledge(output=ConnectionToolOutput(text="3 issues", structured_content={"count": 3}))
        toolkit = ConnectionToolkit(toolset("c1", "linear_mcp", ["list_issues"]), strategy, set())

        result = json.loads(await _function(toolkit, "linear_mcp__list_issues").entrypoint(q="open"))

        assert result["metadata"]["success"] is True
        # The text already carries the result (MCP asks servers to repeat it): sending both doubles the tokens.
        assert result["output"] == {"text": "3 issues"}
        strategy.call_connection_tool.assert_awaited_once_with("c1", "list_issues", {"q": "open"})

    async def test_structured_content_stands_in_for_an_empty_text(self) -> None:
        strategy = knowledge(output=ConnectionToolOutput(text="", structured_content={"count": 3}))
        toolkit = ConnectionToolkit(toolset("c1", "linear_mcp", ["list_issues"]), strategy, set())

        result = json.loads(await _function(toolkit, "linear_mcp__list_issues").entrypoint())

        assert result["output"] == {"text": "", "structured_content": {"count": 3}}

    async def test_a_truncated_output_says_so(self) -> None:
        strategy = knowledge(output=ConnectionToolOutput(text="…", truncated=True))
        toolkit = ConnectionToolkit(toolset("c1", "linear_mcp", ["list_issues"]), strategy, set())

        result = json.loads(await _function(toolkit, "linear_mcp__list_issues").entrypoint())

        assert result["output"] == {"text": "…", "truncated": True}

    async def test_a_tool_error_is_returned_as_a_failure_envelope(self) -> None:
        strategy = knowledge(output=ConnectionToolOutput(is_error=True, text="Issue X not found"))
        toolkit = ConnectionToolkit(toolset("c1", "linear_mcp", ["get_issue"]), strategy, set())

        result = json.loads(await _function(toolkit, "linear_mcp__get_issue").entrypoint(q="X"))

        assert result["metadata"]["success"] is False
        assert result["error"] == "Issue X not found"

    async def test_a_refused_call_carries_its_code_once(self) -> None:
        strategy = knowledge(output=ConnectionToolError("CONNECTION_DISABLED", "off in this conversation"))
        toolkit = ConnectionToolkit(toolset("c1", "linear_mcp", ["list_issues"]), strategy, set())

        result = json.loads(await _function(toolkit, "linear_mcp__list_issues").entrypoint())

        assert result["metadata"]["success"] is False
        assert result["error"] == "CONNECTION_DISABLED: off in this conversation"

    async def test_an_unreachable_service_is_a_failure_not_an_exception(self) -> None:
        strategy = knowledge(output=KnowledgeServiceError("CallConnectionTool failed: unavailable"))
        toolkit = ConnectionToolkit(toolset("c1", "linear_mcp", ["list_issues"]), strategy, set())

        result = json.loads(await _function(toolkit, "linear_mcp__list_issues").entrypoint())

        assert result["metadata"]["success"] is False
        assert "list_issues" in result["error"]


class TestLoadConnectionAction:
    async def test_loading_a_connection_attaches_one_function_per_tool(self) -> None:
        ctx = _ctx(knowledge(toolset("c1", "linear_mcp", ["list_issues", "create_issue"])))

        outcome = await LoadConnectionAction(connection_id="c1").execute(ctx)

        assert outcome.ok
        assert outcome.status == "loaded"
        assert outcome.loaded_functions == ["linear_mcp__create_issue", "linear_mcp__list_issues"]
        assert any(isinstance(tool, ConnectionToolkit) for tool in ctx.base_tools)
        assert "Use team keys." in outcome.message
        # The result, kept in the history, says the functions stay only while the connection is on.
        assert "while the user keeps this connection on" in outcome.message
        assert "rest of this conversation" not in outcome.message
        assert "again" not in outcome.message
        ctx.notify.assert_awaited_once_with(
            "connection_loaded",
            {"connection_id": "c1", "functions": ["linear_mcp__create_issue", "linear_mcp__list_issues"]},
        )

    async def test_a_loaded_connection_is_kept_for_the_conversation(self) -> None:
        ctx = _ctx(knowledge(toolset("c1", "linear_mcp", ["list_issues"])))

        await LoadConnectionAction(connection_id="c1").execute(ctx)

        ctx.context.persist_loaded_connection.assert_awaited_once_with("c1")

    async def test_a_failed_load_is_not_kept(self) -> None:
        ctx = _ctx(knowledge(ConnectionToolError("CONNECTION_DISABLED", "off in this conversation")))

        await LoadConnectionAction(connection_id="c1").execute(ctx)

        ctx.context.persist_loaded_connection.assert_not_awaited()

    async def test_loading_the_same_connection_twice_is_already_loaded(self) -> None:
        strategy = knowledge(toolset("c1", "linear_mcp", ["list_issues"]))
        ctx = _ctx(strategy)
        await LoadConnectionAction(connection_id="c1").execute(ctx)

        outcome = await LoadConnectionAction(connection_id="c1").execute(ctx)

        assert outcome.ok
        assert outcome.status == "already_loaded"
        assert outcome.loaded_functions == ["linear_mcp__list_issues"]
        assert len(ctx.base_tools) == 1
        strategy.get_connection_tools.assert_awaited_once()

    async def test_a_name_taken_by_another_toolkit_is_not_reused(self) -> None:
        ctx = _ctx(knowledge(toolset("c2", "notion", ["search"])))
        ctx.base_tools.append(ConnectionToolkit(toolset("c1", "notion", ["search"]), knowledge(), set()))

        outcome = await LoadConnectionAction(connection_id="c2").execute(ctx)

        assert outcome.loaded_functions != ["notion__search"]

    async def test_a_connection_of_a_shared_provider_gets_its_own_names(self) -> None:
        ctx = _ctx(knowledge(toolset("c2", "notion", ["search"])), shared_providers=frozenset({"notion"}))

        outcome = await LoadConnectionAction(connection_id="c2").execute(ctx)

        assert outcome.loaded_functions == [FunctionName.for_tool("notion", "search", set(), "c2", shared=True)]

    async def test_a_disabled_connection_is_a_readable_failure(self) -> None:
        ctx = _ctx(knowledge(ConnectionToolError("CONNECTION_DISABLED", "off in this conversation")))

        outcome = await LoadConnectionAction(connection_id="c1").execute(ctx)

        assert outcome.ok is False
        assert "CONNECTION_DISABLED" in outcome.message
        assert ctx.base_tools == []

    async def test_a_connection_with_no_tool_is_a_readable_failure(self) -> None:
        ctx = _ctx(knowledge(toolset("c1", "linear_mcp", [])))

        outcome = await LoadConnectionAction(connection_id="c1").execute(ctx)

        assert outcome.ok is False
        assert "no tool" in outcome.message
        assert ctx.base_tools == []

    async def test_an_unreachable_service_is_a_readable_failure(self) -> None:
        ctx = _ctx(knowledge(KnowledgeServiceError("GetConnectionTools failed: unavailable")))

        outcome = await LoadConnectionAction(connection_id="c1").execute(ctx)

        assert outcome.ok is False
        assert "c1" in outcome.message

    async def test_an_unusable_connection_id_is_a_readable_failure(self) -> None:
        ctx = _ctx(knowledge(ValueError("connection_id 'a b' is not a connection id")))

        outcome = await LoadConnectionAction(connection_id="a b").execute(ctx)

        assert outcome.ok is False
        assert "not a connection id" in outcome.message


class TestUnloadConnectionAction:
    async def test_unloading_drops_the_functions_and_the_record(self) -> None:
        ctx = _ctx(knowledge(toolset("c1", "linear_mcp", ["list_issues"])))
        await LoadConnectionAction(connection_id="c1").execute(ctx)

        outcome = await UnloadConnectionAction(connection_id="c1").execute(ctx)

        assert outcome.ok
        assert outcome.status == "unloaded"
        assert outcome.tool_name == "Linear"
        assert ctx.base_tools == []
        ctx.context.forget_loaded_connection.assert_awaited_once_with("c1")

    async def test_unloading_keeps_the_other_connections(self) -> None:
        ctx = _ctx(knowledge())
        ctx.base_tools.extend(
            ConnectionToolkit(toolset(cid, "linear_mcp", ["list_issues"]), knowledge(), set()) for cid in ("c1", "c2")
        )

        await UnloadConnectionAction(connection_id="c1").execute(ctx)

        assert [tool.connection_id for tool in ctx.base_tools] == ["c2"]

    async def test_unloading_a_connection_not_loaded_is_a_readable_failure(self) -> None:
        ctx = _ctx(knowledge())

        outcome = await UnloadConnectionAction(connection_id="c1").execute(ctx)

        assert outcome.ok is False
        assert "not loaded" in outcome.message
        # Forgotten all the same: a record left by an earlier turn must not come back.
        ctx.context.forget_loaded_connection.assert_awaited_once_with("c1")
