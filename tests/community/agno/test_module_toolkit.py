"""ModuleToolkit: what a called tool module's stream becomes for the agent.

The toolkit under test is always real, built on a real ``ModuleContext`` whose tool functions are
the SDK's own (``ModuleContext.create_tool_functions``). Only the remote module is scripted, and it
streams protobuf ``Struct`` frames (:class:`ScriptedCommunication`): numbers reach the toolkit as
floats, a peer's frame may lack fields or carry a code this SDK does not know.

Contract sources: ``docs/gateway_protocol.md`` (sentinels, failure frame, ``fatal``),
``docs/changelog/1.0.7.md`` (relayed events are not results, one log per failure) and the
docstrings of ``module_toolkit.py``.
"""

import asyncio
import json
import logging
import sys
from collections.abc import AsyncGenerator
from typing import Any, ClassVar

import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

from agno.tools.function import Function, FunctionCall, ToolResult
from agno.utils import log as agno_log
from agno.utils.log import agent_logger, set_log_tracebacks, team_logger, workflow_logger

from digitalkin.community.agno.module_toolkit import ModuleToolkit, ReportedToolFailureFilter
from digitalkin.community.agno.toolkits import DkToolkit
from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.models.events import SourceCitation
from digitalkin.models.module.tool_cache import ToolDefinition, ToolModuleInfo
from digitalkin.services.communication.exceptions import ToolCallError
from tests.community.agno.toolkits.toolkit_world import ScriptedCommunication, Wire, World

pytestmark = [pytest.mark.comp_community]


@pytest.fixture(autouse=True)
def _scratch_cwd(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` writes beside the working directory: keep it out of the repo."""
    monkeypatch.chdir(tmp_path)


class Frames:
    """Frames a tool module's gateway streams, written as the protocol doc lists them."""

    START: ClassVar[dict[str, Any]] = {
        "root": {
            "protocol": "stream.start",
            "task_id": "tasks:t9",
            "mission_id": "missions:m1",
            "setup_id": "setups:rag",
            "started_at": "2026-12-02T09:00:00Z",
        }
    }
    END: ClassVar[dict[str, Any]] = {"root": {"protocol": "stream.end"}}
    HEARTBEAT: ClassVar[dict[str, Any]] = {"root": {"protocol": "stream.heartbeat"}, "annotations": {}}
    FIRST: ClassVar[dict[str, Any]] = {"root": {"protocol": "search_documents", "hits": ["doc-1"], "page": 1}}
    LAST: ClassVar[dict[str, Any]] = {"root": {"protocol": "search_documents", "hits": ["doc-7", "doc-9"], "page": 2}}
    DIAGNOSTIC: ClassVar[dict[str, Any]] = {
        "root": {"protocol": "stream.error", "code": "STREAM_IDLE_TIMEOUT", "message": "slow upstream"}
    }
    CUSTOM: ClassVar[dict[str, Any]] = {
        "root": {
            "protocol": "agui_custom",
            "createdAt": "2026-07-10T09:00:00Z",
            "event": {
                "type": "CUSTOM",
                "name": "desktop_stream",
                "value": {"url": "https://6080-x.e2b.app/vnc.html?password=k", "width": 1024},
            },
        }
    }
    SOURCES: ClassVar[dict[str, Any]] = {
        "root": {
            "protocol": "agui_activity_snapshot",
            "event": {
                "type": "ACTIVITY_SNAPSHOT",
                "messageId": "sources-tool",
                "activityType": "sources",
                "content": {"sources": [{"url": "https://a.io/"}]},
                "replace": True,
            },
        }
    }

    @staticmethod
    def fatal(code: str = "MODULE_RUNTIME_ERROR", message: str = "boom") -> dict[str, Any]:
        """A fatal ``stream.error`` as the SDK's gateway emits it.

        Returns:
            The frame.
        """
        return {"root": {"protocol": "stream.error", "code": code, "message": message, "fatal": True}}

    @staticmethod
    def custom(name: str) -> dict[str, Any]:
        """A custom event of the given name.

        Returns:
            The frame.
        """
        return {"root": {"protocol": "agui_custom", "event": {"type": "CUSTOM", "name": name, "value": {"n": 1}}}}

    @staticmethod
    def content(*parts: Any) -> dict[str, Any]:
        """A multimodal ``tool_content`` output.

        Returns:
            The frame.
        """
        return {"root": {"protocol": "tool_content", "content": list(parts)}}


class Rig:
    """A real ``ModuleToolkit`` over a declared tool setup and a scripted remote module."""

    def __init__(
        self,
        frames: list[dict[str, Any]] | None = None,
        *,
        timeout: float = 5,
        allowed: set[str] | None = None,
        info: ToolModuleInfo | None = None,
        callbacks: dict[str, Any] | None = None,
        request_metadata: dict[str, str] | None = None,
        raises: BaseException | None = None,
        hang: bool = False,
    ) -> None:
        """Build the world, declare the tool and wrap it."""
        self.remote = ScriptedCommunication(frames, raises=raises, hang=hang)
        self.world = World(self.remote, callbacks=callbacks, request_metadata=request_metadata)
        self.info = info or World.info()
        self.world.context.tool_cache.add(self.info)
        self.toolkit = ModuleToolkit(self.world.context, self.info, timeout_seconds=timeout, allowed_tools=allowed)

    async def call(self, tool: str = "search_documents", **kwargs: Any) -> str | ToolResult:
        """Call one function of the toolkit the way agno does: its registered entrypoint.

        Returns:
            The tool result.
        """
        return await self.toolkit.async_functions[f"{self.info.slug}__{tool}"].entrypoint(**kwargs)

    async def body(self, **kwargs: Any) -> dict[str, Any]:
        """Call ``search_documents`` and decode its JSON answer.

        Returns:
            The decoded success body.
        """
        result = await self.call(**kwargs)
        assert isinstance(result, str)
        return json.loads(result)

    async def failure(self, **kwargs: Any) -> dict[str, Any]:
        """Call ``search_documents`` expecting a failed call.

        Returns:
            The decoded body carried by the ``ToolCallError``.
        """
        with pytest.raises(ToolCallError) as exc:
            await self.call(**kwargs)
        return json.loads(str(exc.value))


@pytest.mark.contract
class TestToolSurface:
    """What the agent's model is offered: one function per trigger, named and described from the schema."""

    def test_each_trigger_becomes_one_function_with_its_own_schema(self) -> None:
        tools = (
            ToolDefinition(
                name="search",
                description="Search the index.",
                display_name="Search documents",
                parameters_schema={
                    "type": "object",
                    "properties": {"query": {"type": "string"}},
                    "required": ["query"],
                },
            ),
            ToolDefinition(name="list_files", description=""),
        )
        toolkit = Rig(info=World.info(tools=tools)).toolkit

        assert toolkit.functions == {}
        assert {
            name: (function.title, function.description, function.parameters)
            for name, function in toolkit.async_functions.items()
        } == {
            "document_search__search": (
                "Search documents",
                "Search the index.",
                {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]},
            ),
            "document_search__list_files": (
                "List files",
                "Execute the list_files tool.",
                {"type": "object", "properties": {}, "required": []},
            ),
        }

    @pytest.mark.parametrize(
        ("allowed", "kept"),
        [
            (None, ["document_search__read_document", "document_search__search_documents"]),
            ({"read_document"}, ["document_search__read_document"]),
            ({"read_document", "dropped_by_the_module"}, ["document_search__read_document"]),
            ({"document_search__read_document"}, []),
            (set(), []),
        ],
        ids=["all", "second-only", "unknown-name-ignored", "function-name-is-not-a-tool-name", "none"],
    )
    def test_allowed_tools_filters_on_the_sdk_tool_name(self, allowed: set[str] | None, kept: list[str]) -> None:
        assert sorted(Rig(allowed=allowed).toolkit.async_functions) == kept

    @pytest.mark.parametrize(
        ("tool_name", "module_name", "name"),
        [
            ("Document search", "tool-rag", "Document search_toolkit"),
            ("", "tool-rag", "tool-rag_toolkit"),
        ],
    )
    def test_toolkit_is_named_after_the_setup_then_the_module(
        self, tool_name: str, module_name: str, name: str
    ) -> None:
        info = World.info(tool_name=tool_name, module_name=module_name)

        assert Rig(info=info).toolkit.name == name

    def test_labels_come_from_the_setup_name_and_the_trigger_titles(self) -> None:
        tools = (
            ToolDefinition(name="search", description="Search", display_name="Search documents"),
            ToolDefinition(name="list_files", description="List"),
        )
        toolkit = Rig(info=World.info(tools=tools)).toolkit

        assert toolkit.display_labels("document_search__search", {}) == ("Document search", "Search documents")
        assert toolkit.display_labels("document_search__list_files", {}) == ("Document search", "List files")
        assert toolkit.display_labels("document_search__gone", {}) == ("Document search", None)

    def test_title_never_reaches_the_llm(self) -> None:
        tools = (ToolDefinition(name="search", description="Search", display_name="Search documents"),)
        toolkit = Rig(info=World.info(tools=tools)).toolkit

        (function,) = toolkit.async_functions.values()
        assert "title" not in function.to_dict()
        assert "Search documents" not in json.dumps(function.to_dict())

    def test_a_setup_missing_from_the_tool_cache_yields_an_empty_toolkit(self) -> None:
        world = World()

        toolkit = ModuleToolkit(world.context, World.info(setup_id="setups:never-cached"))

        assert (toolkit.tools, toolkit.async_functions) == ([], {})


@pytest.mark.wire
class TestCallReachesTheRemoteModule:
    """One function call is one ``call_module`` on the tool's own setup, with the trigger's protocol."""

    async def test_the_call_targets_the_tool_setup_not_the_agents(self) -> None:
        rig = Rig(
            [Frames.START, Frames.LAST, Frames.END],
            request_metadata={"x-mission-id": "missions:m1", "grpc-timeout": "5S", "authorization": "Bearer t"},
        )

        await rig.call(query="invoices", limit=3)

        assert rig.remote.calls == [
            {
                "address": "rag.internal",
                "port": 50061,
                "input": {"root": {"query": "invoices", "limit": 3, "protocol": "search_documents"}},
                "setup_id": "setups:rag",
                "mission_id": "missions:m1",
                "metadata": {"x-mission-id": "missions:m1", "authorization": "Bearer t"},
            }
        ]

    async def test_each_function_sends_its_own_protocol(self) -> None:
        """A wrapper closing over the loop variable would send the last trigger for every function."""
        rig = Rig([Frames.LAST])

        await rig.call("search_documents", query="a")
        await rig.call("read_document", document_id="doc-7")
        await rig.call("search_documents", query="b")

        assert [call["input"]["root"] for call in rig.remote.calls] == [
            {"query": "a", "protocol": "search_documents"},
            {"document_id": "doc-7", "protocol": "read_document"},
            {"query": "b", "protocol": "search_documents"},
        ]

    @pytest.mark.parametrize(
        ("sent", "received"),
        [
            ({"query": "a", "limit": 2}, {"query": "a", "limit": 2}),
            ({"kwargs": {"query": "a", "limit": 2}}, {"query": "a", "limit": 2}),
            ({"kwargs": {"query": "a"}, "limit": 2}, {"kwargs": {"query": "a"}, "limit": 2}),
            ({"kwargs": "a"}, {"kwargs": "a"}),
            ({"search_documents": {"query": "a"}}, {"query": "a"}),
            ({"search_documents": {"query": "a"}, "limit": 2}, {"limit": 2, "query": "a"}),
            ({"search_documents": {"unknown": 1}}, {"search_documents": {"unknown": 1}}),
            ({"search_documents": "a"}, {"search_documents": "a"}),
            ({"kwargs": {"search_documents": {"limit": 9}}}, {"limit": 9}),
        ],
        ids=[
            "flat",
            "agno-kwargs-wrapper",
            "kwargs-beside-another-key-is-an-argument",
            "kwargs-not-an-object",
            "nested-under-the-tool-name",
            "nested-beside-a-flat-argument",
            "nested-without-a-known-parameter-is-kept",
            "tool-name-key-not-an-object",
            "both-wrappers",
        ],
    )
    async def test_wrapped_arguments_are_unwrapped_before_the_call(
        self, sent: dict[str, Any], received: dict[str, Any]
    ) -> None:
        rig = Rig([Frames.LAST])

        await rig.call(**sent)

        assert rig.remote.calls[0]["input"] == {"root": {**received, "protocol": "search_documents"}}


@pytest.mark.wire
class TestResult:
    """The agent reads the tool's last domain frame, as the wire delivered it."""

    async def test_the_last_domain_frame_is_the_output_and_sentinels_are_not(self) -> None:
        big = 2**53 + 1
        last = {"root": {"protocol": "search_documents", "hits": ["doc-7"], "total": big, "score": 0.25}}
        rig = Rig([Frames.START, Frames.FIRST, Frames.HEARTBEAT, last, Frames.END])

        body = await rig.body(query="invoices")

        assert body["output"] == {
            "root": {"protocol": "search_documents", "hits": ["doc-7"], "total": float(big), "score": 0.25}
        }
        assert isinstance(body["output"]["root"]["total"], float), "a Struct number is a float on arrival"
        assert set(body) == {"output", "metadata"}
        duration = body["metadata"].pop("duration_ms")
        assert isinstance(duration, float)
        assert duration >= 0
        assert body["metadata"] == {
            "module_id": "modules:rag",
            "success": True,
            "cost_tracked": False,
            "tool_metadata": None,
        }

    async def test_the_answer_is_one_line_of_json(self) -> None:
        result = await Rig([Frames.START, Frames.LAST, Frames.END]).call(query="a")

        assert isinstance(result, str)
        assert "\n" not in result
        assert json.loads(result)["output"] == Wire.received(Frames.LAST)

    async def test_cost_metadata_reported_beside_the_output_is_surfaced(self) -> None:
        frame = {**Frames.LAST, "metadata": {"cost_estimate_usd": 0.0125, "api_calls_made": 3, "results_returned": 2}}

        body = await Rig([Frames.START, frame, Frames.END]).body(query="a")

        assert body["metadata"]["cost_tracked"] is True
        assert body["metadata"]["tool_metadata"] == {
            "response_time_ms": None,
            "api_calls_made": 3,
            "cost_estimate_usd": 0.0125,
            "tavily_credits_used": None,
            "search_depth": None,
            "include_raw_content": False,
            "queries_count": 1,
            "results_returned": 2,
            "urls_processed": 0,
        }

    @pytest.mark.parametrize(
        ("metadata", "tracked"),
        [
            ({"cost_estimate_usd": 0.0125, "api_calls_made": 0}, True),
            ({"cost_estimate_usd": 0, "api_calls_made": 0}, True),
            ({"api_calls_made": 2}, True),
            ({"api_calls_made": 0}, False),
        ],
        ids=["cost-without-api-calls", "zero-cost-is-still-a-cost", "api-calls-without-cost", "nothing-reported"],
    )
    async def test_cost_is_tracked_when_the_tool_reports_a_cost_or_an_api_call_count(
        self, metadata: dict[str, Any], tracked: bool
    ) -> None:
        """``_has_cost_metadata``: "True when the tool reported a cost estimate or API-call count"."""
        body = await Rig([Frames.START, {**Frames.LAST, "metadata": metadata}, Frames.END]).body(query="a")

        assert body["metadata"]["cost_tracked"] is tracked
        assert body["metadata"]["tool_metadata"]["api_calls_made"] == metadata["api_calls_made"]
        assert body["metadata"]["tool_metadata"]["cost_estimate_usd"] == metadata.get("cost_estimate_usd")

    async def test_metadata_without_cost_or_api_call_count_is_not_cost_tracked(self) -> None:
        """``ToolCallMetadata.cost_tracked``: "Whether cost metadata is available from the tool"."""
        body = await Rig([Frames.START, {**Frames.LAST, "metadata": {"results_returned": 2}}, Frames.END]).body(
            query="a"
        )

        assert body["metadata"]["cost_tracked"] is False

    @pytest.mark.parametrize(
        ("frames", "result"),
        [
            ([Frames.CUSTOM, Frames.LAST, Frames.END], Frames.LAST),
            ([Frames.FIRST, Frames.custom("custom_app_updated"), Frames.END], Frames.FIRST),
            ([Frames.FIRST, Frames.LAST, Frames.SOURCES, Frames.END], Frames.LAST),
            ([Frames.SOURCES, Frames.FIRST, Frames.CUSTOM, Frames.END], Frames.FIRST),
            ([Frames.START, Frames.CUSTOM, Frames.END], Frames.CUSTOM),
            ([Frames.custom("first"), Frames.custom("second"), Frames.SOURCES, Frames.END], Frames.custom("first")),
        ],
        ids=[
            "event-before-output",
            "event-after-output",
            "sources-after-outputs",
            "events-around-output",
            "event-alone-is-the-result",
            "first-of-several-events-alone",
        ],
    )
    async def test_a_relayed_event_is_the_result_only_when_nothing_else_is(
        self, frames: list[dict[str, Any]], result: dict[str, Any]
    ) -> None:
        """Changelog 1.0.7: a custom event or sources snapshot next to an output is not the tool's result."""
        body = await Rig(frames).body(query="a")

        assert body["output"] == Wire.received(result)
        assert body["metadata"]["success"] is True

    @pytest.mark.parametrize(
        "frames",
        [
            [Frames.START, Frames.DIAGNOSTIC, Frames.LAST, Frames.END],
            [Frames.START, Frames.LAST, Frames.DIAGNOSTIC, Frames.END],
            [Frames.START, Frames.LAST, {"root": {**Frames.DIAGNOSTIC["root"], "fatal": False}}, Frames.END],
        ],
        ids=["diagnostic-first", "diagnostic-last", "explicit-fatal-false"],
    )
    async def test_a_stream_error_without_fatal_is_a_diagnostic_and_the_call_goes_on(
        self, frames: list[dict[str, Any]]
    ) -> None:
        """gateway_protocol.md: a frame without ``fatal`` is non-fatal, only ``fatal=true`` ends a call."""
        body = await Rig(frames).body(query="a")

        assert body["output"] == Wire.received(Frames.LAST)


@pytest.mark.wire
class TestFailure:
    """A failed call raises ``ToolCallError`` whose text is the JSON body the model reads."""

    @pytest.mark.parametrize(
        ("frames", "error"),
        [
            ([], "No successful response received from module"),
            ([Frames.START, Frames.HEARTBEAT, Frames.END], "No successful response received from module"),
            (
                [Frames.START, Frames.fatal(), Frames.END],
                "Failed to call tool 'search_documents': [MODULE_RUNTIME_ERROR] boom",
            ),
            (
                [Frames.START, Frames.LAST, Frames.fatal("SETUP_ACCESS_DENIED", "denied"), Frames.END],
                "Failed to call tool 'search_documents': [SETUP_ACCESS_DENIED] denied",
            ),
            (
                [Frames.START, Frames.fatal("QUOTA_FROM_A_NEWER_PEER", "over quota"), Frames.END],
                "Failed to call tool 'search_documents': [QUOTA_FROM_A_NEWER_PEER] over quota",
            ),
            (
                [{"root": {"protocol": "stream.error", "code": "NOT_FOUND", "fatal": True}}, Frames.END],
                "Failed to call tool 'search_documents': [NOT_FOUND] No successful response received from module",
            ),
            (
                [Frames.CUSTOM, Frames.fatal(), Frames.END],
                "Failed to call tool 'search_documents': [MODULE_RUNTIME_ERROR] boom",
            ),
            (
                [
                    Frames.START,
                    Frames.LAST,
                    {"code": "MODULE_FAILED", "message": "rate limit, retry in 30 s", "retryable": True},
                    Frames.END,
                ],
                "Failed to call tool 'search_documents': [MODULE_FAILED] rate limit, retry in 30 s Retrying may succeed.",
            ),
            (
                [{"code": "MODULE_FAILED", "message": "unknown ticker", "retryable": False}],
                (
                    "Failed to call tool 'search_documents': [MODULE_FAILED] unknown ticker "
                    "Retrying the same call fails again."
                ),
            ),
            (
                [{"code": "MODULE_INIT_FAILED", "short_description": "Error initializing module"}],
                "Failed to call tool 'search_documents': [MODULE_INIT_FAILED] Error initializing module",
            ),
            (
                [{"code": "PERMISSION_DENIED"}],
                "Failed to call tool 'search_documents': [PERMISSION_DENIED] module failed",
            ),
            (
                [Frames.START, {"root": {"protocol": "stream.cancelled", "reason": "user_stop"}}, Frames.END],
                "Failed to call tool 'search_documents': [CANCELLED] user_stop",
            ),
            (
                [Frames.LAST, {"root": {"protocol": "stream.cancelled"}, "annotations": {}}, Frames.END],
                "Failed to call tool 'search_documents': [CANCELLED] cancelled",
            ),
            ([Frames.START, Frames.DIAGNOSTIC, Frames.END], "[STREAM_IDLE_TIMEOUT] slow upstream"),
            ([Frames.DIAGNOSTIC, {"error": "later"}, Frames.END], "[STREAM_IDLE_TIMEOUT] slow upstream"),
            ([{"annotations": {}}, {"error": "first"}, {"error": "quota exceeded"}], "quota exceeded"),
            ([{"error": {"detail": "not text"}}], "No successful response received from module"),
        ],
        ids=[
            "empty-stream",
            "sentinels-only",
            "fatal-error",
            "fatal-error-after-an-output",
            "fatal-error-with-an-unknown-code",
            "fatal-error-without-message",
            "fatal-error-after-a-relayed-event",
            "module-failure-after-an-output-retryable",
            "module-failure-not-retryable",
            "module-failure-short-description",
            "module-failure-code-only",
            "cancelled",
            "cancelled-without-reason-after-an-output",
            "diagnostic-only",
            "diagnostic-outranks-a-later-bare-error",
            "last-bare-error-field",
            "bare-error-not-a-string",
        ],
    )
    async def test_the_agent_reads_why_the_tool_failed(self, frames: list[dict[str, Any]], error: str) -> None:
        body = await Rig(frames).failure(query="a")

        assert set(body) == {"error", "metadata"}, "the error sits once, beside the metadata"
        assert body["error"] == error
        duration = body["metadata"].pop("duration_ms")
        assert isinstance(duration, float)
        assert body["metadata"] == {"module_id": "modules:rag", "success": False}

    async def test_a_call_cut_after_a_partial_output_is_a_failure_not_that_output(self) -> None:
        rig = Rig([Frames.START, Frames.LAST], raises=ConnectionResetError("peer reset the stream"))

        body = await rig.failure(query="a")

        assert body["error"] == "Failed to call tool 'search_documents': peer reset the stream"
        assert rig.remote.closed_streams == 1

    async def test_a_stuck_module_times_out_and_its_stream_is_closed(self) -> None:
        rig = Rig([Frames.START, Frames.LAST], timeout=0.05, hang=True)

        body = await rig.failure(query="a")

        assert body["error"] == "Tool 'search_documents' timed out after 0.05s"
        assert rig.remote.closed_streams == 1, "the remote stream must not outlive the timed-out call"

    async def test_the_next_call_is_not_poisoned_by_a_failed_one(self) -> None:
        rig = Rig([Frames.fatal()])
        await rig.failure(query="a")

        rig.remote.frames = [Frames.START, Frames.LAST, Frames.END]

        assert (await rig.body(query="a"))["output"] == Wire.received(Frames.LAST)


@pytest.mark.unit
class TestExtractErrorMessage:
    """``_extract_error_message`` on the frame kinds a foreign tool function may hand over."""

    @pytest.mark.parametrize(
        ("frame", "text"),
        [
            (None, "No successful response received from module"),
            ({"root": {"protocol": "stream.end"}}, "No successful response received from module"),
            ({"root": {"protocol": "stream.end", "error": "quota exceeded"}}, "quota exceeded"),
            ({"root": {"protocol": "search", "error": 0}}, "No successful response received from module"),
            ({"root": {"protocol": "search", "error": 429}}, "429"),
            ({"error": "plain"}, "plain"),
            ({"error": ["not", "text"]}, "No successful response received from module"),
            (
                {
                    "root": {
                        "protocol": "stream.error",
                        "code": "SETUP_ACCESS_DENIED",
                        "message": "denied",
                        "fatal": True,
                    }
                },
                "[SETUP_ACCESS_DENIED] denied",
            ),
            ({"root": {"protocol": "stream.error", "code": "", "message": "no code"}}, "no code"),
            ({"root": {"protocol": "stream.cancelled", "reason": ""}}, "[CANCELLED] cancelled"),
            ({"code": "MODULE_FAILED", "message": "", "short_description": "short"}, "[MODULE_FAILED] short"),
        ],
    )
    def test_text_of_one_error_frame(self, frame: dict[str, Any] | None, text: str) -> None:
        assert ModuleToolkit._extract_error_message(frame) == text


@pytest.mark.wire
class TestImages:
    """Image parts of a ``tool_content`` output reach the model as images, never as URL text."""

    async def test_images_are_lifted_out_in_order_and_the_text_stays(self) -> None:
        signed = "https://bucket.s3.amazonaws.com/shot.png?X-Amz-Signature=deadbeef"
        frame = Frames.content(
            {"type": "image_url", "image_url": {"url": "https://fs/first.png"}},
            {"type": "text", "text": "1. Clicked at (640, 80)."},
            {"type": "image_url", "image_url": {"url": signed}},
            {"type": "text", "text": "2. Typed."},
        )

        result = await Rig([Frames.START, frame, Frames.END]).call(query="a")

        assert isinstance(result, ToolResult)
        assert [image.url for image in result.images or []] == ["https://fs/first.png", signed]
        body = json.loads(result.content)
        assert body["output"] == {
            "root": {
                "protocol": "tool_content",
                "content": [
                    {"type": "text", "text": "1. Clicked at (640, 80)."},
                    {"type": "text", "text": "2. Typed."},
                ],
            }
        }
        assert body["metadata"]["success"] is True
        assert "X-Amz-Signature" not in result.content, "a presigned URL expires: the model must not quote it"
        assert "first.png" not in result.content

    async def test_text_only_content_stays_a_plain_string(self) -> None:
        frame = Frames.content({"type": "text", "text": "no image here"})

        result = await Rig([frame]).call(query="a")

        assert isinstance(result, str)
        assert json.loads(result)["output"] == frame

    @pytest.mark.parametrize(
        "output",
        [
            "plain",
            {"root": "not-an-object"},
            {"root": {"protocol": "agui_run_finished", "content": [{"type": "image_url", "image_url": {"url": "u"}}]}},
            {"root": {"protocol": "tool_content", "content": "just text"}},
            {"root": {"protocol": "tool_content", "content": [{"type": "image_url", "image_url": None}]}},
            {"root": {"protocol": "tool_content", "content": [{"type": "image_url", "image_url": {"url": ""}}]}},
            {"root": {"protocol": "tool_content", "content": [{"type": "text", "image_url": {"url": "u"}}, "raw"]}},
        ],
        ids=[
            "string",
            "root-not-an-object",
            "other-protocol",
            "content-not-a-list",
            "image-part-without-url-object",
            "empty-url",
            "url-on-a-text-part",
        ],
    )
    def test_an_output_without_a_usable_image_is_returned_as_given(self, output: Any) -> None:
        payload, urls = ModuleToolkit._extract_images(output)

        assert urls == []
        assert payload is output

    def test_extraction_leaves_the_tools_own_output_untouched(self) -> None:
        output = Frames.content(
            {"type": "text", "text": "kept"}, {"type": "image_url", "image_url": {"url": "https://fs/a.png"}}
        )
        before = json.dumps(output)

        payload, urls = ModuleToolkit._extract_images(output)

        assert json.dumps(output) == before
        assert urls == ["https://fs/a.png"]
        assert payload == Frames.content({"type": "text", "text": "kept"})


@pytest.mark.wire
class TestRelayCustomEvent:
    """A tool's custom events are replayed on the agent's stream; nothing else of its run is."""

    async def test_a_custom_event_is_relayed_with_its_metadata_and_without_the_tools_run_id(self) -> None:
        """The relayed event is rebuilt from the tool's name, value and metadata: nothing else of its run crosses."""
        frame = {
            "root": {
                "protocol": "agui_custom",
                "event": {
                    "type": "CUSTOM",
                    "name": "live_view",
                    "value": {"url": "https://x", "width": 1024},
                    "subagentRunId": "tool-inner",
                    "metadata": {"digitalkin": {"name": "tool"}},
                    "timestamp": 1_765_530_000_000,
                    "rawEvent": {"provider": "e2b", "sandbox": "sbx-1"},
                },
            }
        }
        rig = Rig([Frames.START, frame, Frames.LAST, Frames.END])

        body = await rig.body(query="a")

        assert rig.world.sent_events() == [
            {
                "type": "CUSTOM",
                "name": "live_view",
                "value": {"url": "https://x", "width": 1024.0},
                "metadata": {"digitalkin": {"name": "tool"}},
            }
        ]
        assert [message.root.protocol for message in rig.world.sent] == ["agui_custom"]
        assert body["output"] == Wire.received(Frames.LAST)

    async def test_only_custom_events_of_the_tools_run_are_relayed(self) -> None:
        """Relaying the tool's run or text lifecycle would nest a second run inside the agent's own."""
        frames = [
            Frames.START,
            {"root": {"protocol": "agui_run_started", "event": {"type": "RUN_STARTED", "name": "looks_custom"}}},
            Frames.custom("kept_one"),
            {"root": {"protocol": "agui_text_message_content", "event": {"type": "TEXT", "name": "x", "delta": "hi"}}},
            {"root": {"protocol": "agui_custom", "event": {"type": "CUSTOM", "value": {"nameless": True}}}},
            {"root": {"protocol": "agui_custom", "event": {"type": "CUSTOM", "name": "", "value": 1}}},
            {"root": {"protocol": "agui_custom", "event": "not-an-object"}},
            Frames.custom("kept_two"),
            {"root": {"protocol": "agui_run_finished", "event": {"type": "RUN_FINISHED"}}},
            Frames.END,
        ]
        rig = Rig(frames)

        await rig.call(query="a")

        assert [event["name"] for event in rig.world.sent_events()] == ["kept_one", "kept_two"]

    @pytest.mark.parametrize("message", [{}, {"annotations": {}}, {"root": "not-a-dict"}, {"root": None}])
    async def test_a_malformed_message_is_ignored(self, message: dict[str, Any]) -> None:
        world = World()

        await ModuleToolkit._relay_custom_event(world.context, message)

        assert world.sent == []

    async def test_a_broken_agent_stream_never_fails_the_tool_call(self) -> None:
        attempts: list[Any] = []

        async def closed(message: Any) -> None:
            await asyncio.sleep(0)
            attempts.append(message)
            msg = "stream closed"
            raise RuntimeError(msg)

        rig = Rig([Frames.CUSTOM, Frames.SOURCES, Frames.LAST, Frames.END], callbacks={"send_message": closed})

        body = await rig.body(query="a")

        assert body["output"] == Wire.received(Frames.LAST)
        assert [message.root.protocol for message in attempts] == ["agui_custom", "agui_activity_snapshot"]

    async def test_outside_a_running_job_events_are_dropped_and_the_call_succeeds(self) -> None:
        rig = Rig([Frames.CUSTOM, Frames.SOURCES, Frames.LAST, Frames.END], callbacks={})

        assert (await rig.body(query="a"))["output"] == Wire.received(Frames.LAST)


@pytest.mark.wire
class TestRelaySources:
    """A tool's ``sources`` activity is merged into the agent run's single list, never forwarded as is."""

    @staticmethod
    def _snapshot(*sources: Any, activity: str = "sources") -> dict[str, Any]:
        return Wire.received({
            "root": {
                "protocol": "agui_activity_snapshot",
                "event": {
                    "type": "ACTIVITY_SNAPSHOT",
                    "messageId": "sources-tool",
                    "activityType": activity,
                    "content": {"sources": list(sources)},
                    "replace": True,
                },
            }
        })

    async def test_tool_sources_join_the_agents_list_deduplicated_on_the_url(self) -> None:
        tool = World()
        kit = DkToolkit(name="search", tools=[], context=tool.context)
        await kit._cite("https://b.io/doc", title="B")
        await kit._cite("https://a.io/x#frag", description="from the tool")
        agent = World()
        agent.context.agui_run = AgUiRunState()
        await agent.context.agui_run.cite(agent.context, SourceCitation(url="https://a.io/x"), None)

        for message in tool.sent:
            await ModuleToolkit._relay_custom_event(agent.context, Wire.received(message.model_dump(mode="json")))

        events = agent.sent_events()
        assert {message.root.protocol for message in agent.sent} == {"agui_activity_snapshot"}
        assert {event["messageId"] for event in events} == {f"sources-{agent.context.agui_run.sources_id}"}
        assert events[-1]["content"] == {
            "sources": [
                {"url": "https://a.io/x", "description": "from the tool"},
                {"url": "https://b.io/doc", "title": "B"},
            ]
        }

    async def test_one_bad_source_does_not_stop_the_others(self) -> None:
        agent = World()
        agent.context.agui_run = AgUiRunState()
        frame = self._snapshot(
            {"url": "javascript:alert(1)"},
            {"url": "https://ok.io/", "title": "first valid"},
            "not-an-object",
            {"title": "no url"},
            {"url": "https://also-ok.io/doc"},
        )

        await ModuleToolkit._relay_custom_event(agent.context, frame)

        assert agent.sent_events()[-1]["content"] == {
            "sources": [{"url": "https://ok.io/", "title": "first valid"}, {"url": "https://also-ok.io/doc"}]
        }

    async def test_without_an_agent_run_the_snapshot_is_forwarded_for_the_next_relay(self) -> None:
        middle = World()

        await ModuleToolkit._relay_custom_event(middle.context, self._snapshot({"url": "https://a.io/"}))

        assert middle.sent_events() == [
            {
                "type": "ACTIVITY_SNAPSHOT",
                "messageId": "sources-tool",
                "activityType": "sources",
                "content": {"sources": [{"url": "https://a.io/"}]},
                "replace": True,
            }
        ]

    @pytest.mark.parametrize("with_run", [True, False])
    async def test_other_activities_and_malformed_sources_are_dropped(self, with_run: bool) -> None:
        world = World()
        if with_run:
            world.context.agui_run = AgUiRunState()
        plan = self._snapshot({"url": "https://a.io/"}, activity="PLAN")
        no_list = Wire.received({
            "root": {
                "protocol": "agui_activity_snapshot",
                "event": {"activityType": "sources", "content": {"sources": {"url": "https://a.io/"}}},
            }
        })
        no_content = Wire.received({
            "root": {"protocol": "agui_activity_snapshot", "event": {"activityType": "sources", "content": "text"}}
        })

        for frame in (plan, no_list, no_content):
            await ModuleToolkit._relay_custom_event(world.context, frame)

        assert world.sent == []


@pytest.mark.regression
class TestFailureLogging:
    """One tool failure is one SDK warning, and agno's traceback of it is dropped (changelog 1.0.7)."""

    @staticmethod
    def _raise(error: Exception) -> None:
        raise error

    @staticmethod
    def _record(error: Exception | None, level: int = logging.ERROR) -> logging.LogRecord:
        exc_info = None
        if error is not None:
            try:
                raise error
            except type(error):
                exc_info = sys.exc_info()
        return logging.LogRecord("agno", level, __file__, 1, "msg", None, exc_info)

    @pytest.mark.parametrize(
        ("error", "level", "kept"),
        [
            (ToolCallError("reported"), logging.ERROR, False),
            (ToolCallError("reported"), logging.CRITICAL, False),
            (ToolCallError("reported"), logging.WARNING, True),
            (ValueError("unexpected"), logging.ERROR, True),
            (None, logging.ERROR, True),
        ],
    )
    def test_the_filter_drops_only_an_error_record_of_a_tool_call_error(
        self, error: Exception | None, level: int, kept: bool
    ) -> None:
        assert ReportedToolFailureFilter().filter(self._record(error, level)) is kept

    def test_the_filter_reads_the_handled_error_when_the_record_has_none(self) -> None:
        """An agno ``log_error`` carries no exc_info unless tracebacks are on; the error is the one being handled."""
        keep = ReportedToolFailureFilter().filter
        error_record = logging.LogRecord("agno", logging.ERROR, __file__, 1, "msg", None, None)
        try:
            self._raise(ToolCallError("reported"))
        except ToolCallError:
            assert keep(error_record) is False
        try:
            self._raise(ValueError("unexpected"))
        except ValueError:
            assert keep(error_record) is True
        assert keep(error_record) is True

    @pytest.mark.parametrize("tracebacks", [False, True])
    async def test_agno_logs_one_warning_and_no_error_for_a_tool_call_error(
        self, tracebacks: bool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A real agno FunctionCall raising ToolCallError: its warning stays, even with a traceback; its error goes."""

        async def search() -> str:
            await asyncio.sleep(0)
            raise ToolCallError(json.dumps({"error": "[MODULE_FAILED] rate limit"}))

        records: list[logging.LogRecord] = []
        handler = logging.Handler()
        handler.emit = records.append  # type: ignore[method-assign]
        log_filter = ReportedToolFailureFilter()
        monkeypatch.setattr(agno_log, "logger", agent_logger)
        monkeypatch.setattr(agent_logger, "disabled", False)
        previous, level = agno_log.log_tracebacks, agent_logger.level
        agent_logger.setLevel(logging.WARNING)
        set_log_tracebacks(tracebacks)
        agent_logger.addHandler(handler)
        agent_logger.addFilter(log_filter)
        try:
            result = await FunctionCall(function=Function.from_callable(search), arguments={}).aexecute()
        finally:
            agent_logger.removeHandler(handler)
            agent_logger.removeFilter(log_filter)
            set_log_tracebacks(previous)
            agent_logger.setLevel(level)

        assert result.status == "failure"
        assert [r.levelno for r in records if r.levelno >= logging.WARNING] == [logging.WARNING]
        assert "[MODULE_FAILED] rate limit" in records[-1].getMessage()

    async def test_a_failing_call_logs_one_sdk_warning_without_traceback(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        rig = Rig([Frames.START, {"code": "MODULE_FAILED", "message": "rate limit"}, Frames.END])

        with caplog.at_level("WARNING", logger="digitalkin"), pytest.raises(ToolCallError) as exc:
            await rig.call(query="a")

        warnings = [r for r in caplog.records if r.levelno >= logging.WARNING and "search_documents" in r.getMessage()]
        assert len(warnings) == 1
        assert warnings[0].levelno == logging.WARNING
        assert warnings[0].exc_info is None
        assert exc.value.__suppress_context__ is True
        assert exc.value.__cause__ is None

    async def test_an_unexpected_transport_error_is_logged_with_its_traceback(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Only a failure the tool itself reported is logged bare; a transport surprise keeps its traceback."""
        rig = Rig([Frames.START], raises=ConnectionResetError("peer reset the stream"))

        with caplog.at_level("WARNING", logger="digitalkin"), pytest.raises(ToolCallError):
            await rig.call(query="a")

        traced = [r for r in caplog.records if r.exc_info is not None and "search_documents" in r.getMessage()]
        assert [type(r.exc_info[1]) for r in traced if r.exc_info] == [ConnectionResetError]

    def test_toolkit_installs_the_filter_on_every_agno_logger_once(self) -> None:
        Rig()
        Rig()

        for agno_logger in (agent_logger, team_logger, workflow_logger):
            assert sum(isinstance(f, ReportedToolFailureFilter) for f in agno_logger.filters) == 1


@pytest.mark.unit
class TestForeignToolFunction:
    """``_drain`` behind a tool function that does not raise on failure frames (not the SDK's own)."""

    @staticmethod
    async def _stream(*frames: dict[str, Any]) -> AsyncGenerator[dict[str, Any], None]:
        for frame in frames:
            await asyncio.sleep(0)
            yield Wire.received(frame)

    async def test_last_output_last_error_and_frame_count_are_kept(self) -> None:
        world = World()
        first_error = {"root": {"protocol": "stream.cancelled", "reason": "user_stop"}}
        frames = (Frames.START, Frames.FIRST, first_error, Frames.LAST, Frames.fatal(), Frames.CUSTOM, Frames.END)

        success, error, count = await ModuleToolkit._drain(world.context, self._stream(*frames))

        assert success == Wire.received(Frames.LAST)
        assert error == Wire.received(Frames.fatal())
        assert count == 7
        assert [event["name"] for event in world.sent_events()] == ["desktop_stream"]

    @pytest.mark.parametrize(
        ("frames", "kept"),
        [
            (
                (Frames.START, Frames.FIRST, {"root": {"protocol": "stream.cancelled", "reason": "user_stop"}}),
                {"root": {"protocol": "stream.cancelled", "reason": "user_stop"}},
            ),
            (
                (
                    {"error": "bare first"},
                    {"root": {"protocol": "stream.cancelled", "reason": "shutdown"}},
                    {"error": "bare later"},
                    Frames.END,
                ),
                {"root": {"protocol": "stream.cancelled", "reason": "shutdown"}},
            ),
            (({"error": "bare first"}, Frames.fatal(), {"error": "bare later"}, Frames.END), Frames.fatal()),
            (({"error": "bare first"}, {"error": "bare later"}, Frames.END), {"error": "bare later"}),
        ],
        ids=["cancelled-after-an-output", "cancelled-between-bare-errors", "fatal-between-bare-errors", "bare-only"],
    )
    async def test_a_sentinel_failure_is_the_error_and_outranks_a_bare_error_field(
        self, frames: tuple[dict[str, Any], ...], kept: dict[str, Any]
    ) -> None:
        """``_drain``: "A ``stream.error``/``stream.cancelled`` outranks a bare ``error`` field"."""
        _success, error, count = await ModuleToolkit._drain(World().context, self._stream(*frames))

        assert error == Wire.received(kept)
        assert count == len(frames)

    async def test_a_relayed_event_is_not_a_success_once_an_error_was_seen(self) -> None:
        world = World()

        success, error, _count = await ModuleToolkit._drain(
            world.context, self._stream(Frames.CUSTOM, Frames.fatal(), Frames.END)
        )

        assert success is None
        assert error == Wire.received(Frames.fatal())
