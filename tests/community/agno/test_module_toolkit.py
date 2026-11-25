"""Tests for ModuleToolkit's handling of a called tool's output and event stream.

Behaviours pinned here:

* Sentinel-protocol parsing: only the last domain frame and the last error frame
  are kept; ``stream.error`` surfaces as ``[CODE] message`` and ``stream.cancelled``
  as ``[CANCELLED] reason``.
* A tool that returns images emits OpenAI-style content parts. JSON-serialized into
  the tool message they would reach the model as a URL in text, never as an image.
  They are lifted into `ToolResult.images`, which Agno re-attaches as a user message.
* A called tool streams AG-UI events on its own gRPC job, which the frontend never
  reads. Custom events are relayed onto the agent's stream; nothing else is.
"""

import asyncio
import json
from collections.abc import AsyncGenerator, Awaitable, Callable
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

from agno.tools.function import ToolResult

from digitalkin.community.agno.module_toolkit import ModuleToolkit
from digitalkin.models.module.ag_ui import AgUiOutput
from digitalkin.models.module.tool_cache import ToolDefinition, ToolModuleInfo
from digitalkin.models.services.registry import RegistryModuleType
from digitalkin.services.communication.exceptions import ToolCallError


def _toolkit() -> ModuleToolkit:
    """Build a ModuleToolkit without running __init__ (which needs a live context)."""
    toolkit = ModuleToolkit.__new__(ModuleToolkit)
    toolkit._tool_module_info = MagicMock(module_id="mod_1", setup_id="setup_1")
    toolkit._context = MagicMock(session=MagicMock(job_id="job_1"))
    return toolkit


def _context(send_message: object | None = None) -> SimpleNamespace:
    """An agent ModuleContext stub exposing only the callbacks the relay touches."""
    callbacks = SimpleNamespace() if send_message is None else SimpleNamespace(send_message=send_message)
    return SimpleNamespace(callbacks=callbacks)


def _custom_event_message(name: str = "desktop_stream") -> dict:
    """A streamed tool message, shaped as json_format.MessageToDict produces it.

    Keys are camelCase and Struct numbers arrive as floats (1024 -> 1024.0).
    """
    return {
        "root": {
            "protocol": "agui_custom",
            "createdAt": "2026-07-10T09:00:00Z",
            "event": {
                "type": "CUSTOM",
                "name": name,
                "value": {"url": "https://6080-x.e2b.app/vnc.html?password=k", "width": 1024.0},
            },
        },
    }


def _screenshot_output(text: str = "1. Clicked at (640, 80).") -> dict:
    return {
        "root": {
            "protocol": "tool_content",
            "content": [
                {"type": "text", "text": text},
                {"type": "image_url", "image_url": {"url": "https://fs/shot.png"}},
            ],
        }
    }


def _tool_def() -> MagicMock:
    return MagicMock(parameter_names=set())


def _wrapper(frames: list[dict]) -> Callable[..., Awaitable[str | ToolResult]]:
    """Build the toolkit's agno wrapper around a fake tool that replays ``frames``."""

    async def fn(**_kwargs: object) -> AsyncGenerator[dict, None]:
        for frame in frames:
            await asyncio.sleep(0)
            yield frame

    toolkit = _toolkit()
    toolkit._timeout = 5
    toolkit._tool_module_info.slug = "slug"
    tool_def = _tool_def()
    tool_def.name = "search"
    return toolkit._create_tool_wrapper(tool_def, fn)


def _failure(frames: list[dict]) -> dict:
    """Run the wrapper on ``frames``; a failure raises ``ToolCallError`` whose text is the JSON body."""
    with pytest.raises(ToolCallError) as exc:
        asyncio.run(_wrapper(frames)())
    return json.loads(str(exc.value))


class TestWrapperKeepsLastFrames:
    def test_returns_last_domain_frame(self):
        frames = [
            {"root": {"protocol": "stream.start"}},
            {"root": {"protocol": "search", "results": [1]}},
            {"root": {"protocol": "search", "results": [2]}},
            {"root": {"protocol": "stream.end"}},
        ]
        body = json.loads(asyncio.run(_wrapper(frames)()))
        assert body["output"] == {"root": {"protocol": "search", "results": [2]}}
        assert "input_kwargs" not in body["metadata"]

    def test_custom_event_after_the_output_is_not_the_result(self):
        """A tool that announces its result to the front after sending it keeps its output."""
        output = {"root": {"protocol": "search", "results": [1]}}
        frames = [output, _custom_event_message("custom_app_updated"), {"root": {"protocol": "stream.end"}}]
        body = json.loads(asyncio.run(_wrapper(frames)()))
        assert body["output"] == output

    def test_custom_event_before_the_output_is_not_the_result(self):
        output = {"root": {"protocol": "search", "results": [1]}}
        body = json.loads(asyncio.run(_wrapper([_custom_event_message(), output])()))
        assert body["output"] == output

    def test_sources_snapshot_after_the_output_is_not_the_result(self):
        """Citations usually follow the results: the snapshot is relayed, the results stay the output."""
        output = {"root": {"protocol": "search", "results": [1]}}
        snapshot = {
            "root": {
                "protocol": "agui_activity_snapshot",
                "event": {"type": "ACTIVITY_SNAPSHOT", "activityType": "sources", "content": {"sources": []}},
            }
        }
        body = json.loads(asyncio.run(_wrapper([output, snapshot, {"root": {"protocol": "stream.end"}}])()))
        assert body["output"] == output

    def test_error_after_a_custom_event_fails_the_call(self):
        """A relayed event is not a result: the agent reads the tool's error, not a success."""
        frames = [_custom_event_message(), {"root": {"protocol": "stream.error", "code": "X", "message": "boom"}}]
        body = _failure(frames)
        assert body["error"] == "[X] boom"

    def test_custom_event_alone_is_the_result(self):
        """A tool that only streams a custom event still succeeds, as before."""
        event = _custom_event_message()
        body = json.loads(asyncio.run(_wrapper([event, {"root": {"protocol": "stream.end"}}])()))
        assert body["output"] == event

    def test_body_is_compact_json(self):
        result = asyncio.run(_wrapper([{"root": {"protocol": "search", "results": [1]}}])())
        assert "\n" not in result

    def test_a_failure_carries_its_error_once(self):
        body = _failure([{"root": {"protocol": "stream.error", "code": "X", "message": "boom"}}])
        assert body["error"] == "[X] boom"
        assert set(body["metadata"]) == {"module_id", "success", "duration_ms"}

    def test_sentinel_only_stream_is_a_failure(self):
        frames = [
            {"root": {"protocol": "stream.start"}},
            {"root": {"protocol": "stream.error", "code": "X", "message": "boom", "fatal": True}},
            {"root": {"protocol": "stream.end"}},
        ]
        body = _failure(frames)
        assert body["error"] == "[X] boom"
        assert body["metadata"]["success"] is False

    def test_cancelled_sentinel_is_a_failure_not_a_result(self):
        frames = [
            {"root": {"protocol": "stream.start"}},
            {"root": {"protocol": "stream.cancelled", "reason": "user_stop"}},
            {"root": {"protocol": "stream.end"}},
        ]
        body = _failure(frames)
        assert body["error"] == "[CANCELLED] user_stop"

    def test_sentinel_error_outranks_a_later_bare_error_field(self):
        frames = [
            {"root": {"protocol": "stream.error", "code": "X", "message": "boom"}},
            {"error": "later"},
        ]
        body = _failure(frames)
        assert body["error"] == "[X] boom"

    def test_raising_tool_reaches_the_agent_with_its_message(self):
        frames = [
            {"code": "MODULE_FAILED", "message": "rate limit, retry in 30 s", "retryable": True},
            {"root": {"protocol": "stream.end"}},
        ]
        body = _failure(frames)
        assert body["error"] == "[MODULE_FAILED] rate limit, retry in 30 s Retrying may succeed."

    def test_module_failure_outranks_a_later_bare_error_field(self):
        body = _failure([{"code": "PERMISSION_DENIED", "message": "denied"}, {"error": "later"}])
        assert body["error"] == "[PERMISSION_DENIED] denied"

    def test_frames_without_root_fall_back_to_error_field(self):
        body = _failure([{"annotations": {}}, {"error": "quota exceeded"}])
        assert body["error"] == "quota exceeded"

    def test_empty_stream_returns_default_error(self):
        body = _failure([])
        assert body["error"] == "No successful response received from module"


class TestExtractErrorMessage:
    def test_stream_error_surfaces_code_and_message(self):
        frame = {
            "root": {"protocol": "stream.error", "code": "SETUP_ACCESS_DENIED", "message": "denied", "fatal": True}
        }
        assert ModuleToolkit._extract_error_message(frame) == "[SETUP_ACCESS_DENIED] denied"

    def test_stream_cancelled_surfaces_reason(self):
        frame = {"root": {"protocol": "stream.cancelled", "reason": "user_stop"}}
        assert ModuleToolkit._extract_error_message(frame) == "[CANCELLED] user_stop"

    def test_module_failure_carries_the_no_retry_hint(self):
        frame = {"code": "MODULE_FAILED", "message": "unknown ticker", "retryable": False}
        assert ModuleToolkit._extract_error_message(frame) == (
            "[MODULE_FAILED] unknown ticker Retrying the same call fails again."
        )

    def test_module_failure_without_message_uses_its_short_description(self):
        frame = {"code": "MODULE_INIT_FAILED", "short_description": "Error initializing module"}
        assert ModuleToolkit._extract_error_message(frame) == "[MODULE_INIT_FAILED] Error initializing module"

    def test_domain_error_field_fallback(self):
        frame = {"root": {"protocol": "stream.end", "error": "quota exceeded"}}
        assert ModuleToolkit._extract_error_message(frame) == "quota exceeded"

    def test_none_returns_default(self):
        assert ModuleToolkit._extract_error_message(None) == "No successful response received from module"

    def test_no_error_field_returns_default(self):
        assert (
            ModuleToolkit._extract_error_message({"root": {"protocol": "stream.end"}})
            == "No successful response received from module"
        )


class TestExtractImages:
    def test_pulls_image_urls_out_and_keeps_text(self):
        payload, urls = ModuleToolkit._extract_images(_screenshot_output())

        assert urls == ["https://fs/shot.png"]
        assert payload["root"]["content"] == [{"type": "text", "text": "1. Clicked at (640, 80)."}]

    def test_does_not_mutate_the_original_output(self):
        output = _screenshot_output()
        ModuleToolkit._extract_images(output)
        assert len(output["root"]["content"]) == 2

    def test_multiple_images_preserve_order(self):
        output = {
            "root": {
                "protocol": "tool_content",
                "content": [
                    {"type": "image_url", "image_url": {"url": "a.png"}},
                    {"type": "image_url", "image_url": {"url": "b.png"}},
                ],
            }
        }
        _payload, urls = ModuleToolkit._extract_images(output)
        assert urls == ["a.png", "b.png"]

    def test_text_only_tool_content_is_untouched(self):
        output = {"root": {"protocol": "tool_content", "content": "just text"}}
        payload, urls = ModuleToolkit._extract_images(output)
        assert urls == []
        assert payload is output

    def test_other_protocols_are_untouched(self):
        output = {"root": {"protocol": "agui_run_finished", "event": {}}}
        payload, urls = ModuleToolkit._extract_images(output)
        assert urls == []
        assert payload is output

    def test_string_output_is_untouched(self):
        payload, urls = ModuleToolkit._extract_images("plain")
        assert (payload, urls) == ("plain", [])

    def test_malformed_image_part_is_kept_as_text_not_crashing(self):
        output = {"root": {"protocol": "tool_content", "content": [{"type": "image_url", "image_url": None}]}}
        payload, urls = ModuleToolkit._extract_images(output)
        assert urls == []
        assert payload is output


class TestHandleSuccess:
    def test_returns_tool_result_with_images_when_tool_returned_screenshots(self):
        result = _toolkit()._handle_success("computer_use", _screenshot_output(), 12.0)

        assert isinstance(result, ToolResult)
        assert [image.url for image in result.images] == ["https://fs/shot.png"]

    def test_image_url_is_not_duplicated_into_the_text_body(self):
        result = _toolkit()._handle_success("computer_use", _screenshot_output(), 12.0)

        assert isinstance(result, ToolResult)
        assert "https://fs/shot.png" not in result.content
        # The textual part of the tool output still reaches the model.
        assert "Clicked at (640, 80)." in result.content

    def test_body_stays_valid_json_with_output_and_metadata(self):
        result = _toolkit()._handle_success("computer_use", _screenshot_output(), 12.0)

        assert isinstance(result, ToolResult)
        body = json.loads(result.content)
        assert body["output"]["root"]["protocol"] == "tool_content"
        assert body["metadata"]["success"] is True

    def test_returns_a_plain_string_when_there_is_no_image(self):
        output = {"root": {"protocol": "tool_content", "content": "no image here"}}
        result = _toolkit()._handle_success("some_tool", output, 5.0)

        assert isinstance(result, str)
        assert json.loads(result)["output"] == output

    def test_the_signed_url_never_reaches_the_model_as_text(self):
        """A presigned S3 URL expires; the model must not quote it back to the user."""
        signed = "https://bucket.s3.amazonaws.com/shot.png?X-Amz-Signature=deadbeef"
        output = {
            "root": {
                "protocol": "tool_content",
                "content": [
                    {"type": "text", "text": "done"},
                    {"type": "image_url", "image_url": {"url": signed}},
                ],
            }
        }
        result = _toolkit()._handle_success("computer_use", output, 1.0)

        assert isinstance(result, ToolResult)
        assert "X-Amz-Signature" not in result.content
        # …but it does reach the provider through the vision channel.
        assert result.images[0].url == signed


class TestRelayCustomEvent:
    def test_relays_a_custom_event_onto_the_agent_stream(self):
        sent: list[object] = []

        async def send(message: object) -> None:
            sent.append(message)

        asyncio.run(ModuleToolkit._relay_custom_event(_context(send), _custom_event_message()))

        assert len(sent) == 1
        relayed = sent[0]
        assert isinstance(relayed, AgUiOutput)
        assert relayed.root.protocol == "agui_custom"
        assert relayed.root.event.name == "desktop_stream"
        assert relayed.root.event.value["url"].startswith("https://6080-x.e2b.app")

    def test_does_not_relay_the_tools_run_lifecycle_events(self):
        """Relaying them would nest a second run inside the agent's own."""
        sent: list[object] = []

        async def send(message: object) -> None:
            sent.append(message)

        context = _context(send)
        for protocol in ("agui_run_started", "agui_text_message_content", "agui_run_finished", "tool_content"):
            asyncio.run(ModuleToolkit._relay_custom_event(context, {"root": {"protocol": protocol}}))

        assert sent == []

    def test_ignores_a_custom_event_without_a_name(self):
        send = AsyncMock()
        message = {"root": {"protocol": "agui_custom", "event": {"value": {"a": 1}}}}

        asyncio.run(ModuleToolkit._relay_custom_event(_context(send), message))

        send.assert_not_awaited()

    def test_a_failing_callback_is_swallowed(self):
        """A broken agent stream must never fail the tool call."""
        send = AsyncMock(side_effect=RuntimeError("stream closed"))

        asyncio.run(ModuleToolkit._relay_custom_event(_context(send), _custom_event_message()))

        send.assert_awaited_once()

    def test_missing_callback_is_a_no_op(self):
        """The toolkit is constructible outside a running job."""
        asyncio.run(ModuleToolkit._relay_custom_event(_context(), _custom_event_message()))

    def test_malformed_message_is_a_no_op(self):
        send = AsyncMock()

        for message in ({}, {"annotations": {}}, {"root": "not-a-dict"}):
            asyncio.run(ModuleToolkit._relay_custom_event(_context(send), message))

        send.assert_not_awaited()


class TestRelaySources:
    """A tool's ``sources`` activity is merged into the agent run's single list, never forwarded as is."""

    @staticmethod
    def _wire(output: AgUiOutput) -> dict:
        """The frame exactly as the relay receives it (Struct round trip, as ``call_module`` yields)."""
        from google.protobuf import json_format, struct_pb2

        s = struct_pb2.Struct()
        s.update(output.model_dump(mode="json"))
        return json_format.MessageToDict(s)

    async def test_parent_relay_parent_keeps_every_source(self) -> None:
        from digitalkin.community.agno.toolkits import DkToolkit
        from digitalkin.mixins.agui_mixin import AgUiRunState
        from digitalkin.models.events import SourceCitation

        tool_send = AsyncMock()
        tool = DkToolkit(
            name="search",
            tools=[],
            context=SimpleNamespace(callbacks=SimpleNamespace(send_message=tool_send), agui_run=None),
        )
        await tool._cite("https://b.io/doc", title="B")
        await tool._cite("https://a.io/x#frag", description="from the tool")

        agent_send = AsyncMock()
        agent = SimpleNamespace(
            callbacks=SimpleNamespace(send_message=agent_send),
            agui_run=AgUiRunState(),
            session=SimpleNamespace(current_ids=dict),
        )
        await agent.agui_run.cite(agent, SourceCitation(url="https://a.io/x"), None)
        for frame in (c.args[0] for c in tool_send.await_args_list):
            await ModuleToolkit._relay_custom_event(agent, self._wire(frame))  # type: ignore[arg-type]

        last = agent_send.await_args_list[-1].args[0].model_dump(mode="json")["root"]["event"]
        assert last["messageId"] == f"sources-{agent.agui_run.sources_id}"
        assert last["content"] == {
            "sources": [
                {"url": "https://a.io/x", "description": "from the tool"},
                {"url": "https://b.io/doc", "title": "B"},
            ]
        }
        assert {call.args[0].root.protocol for call in agent_send.await_args_list} == {"agui_activity_snapshot"}

    async def test_without_an_agent_run_the_snapshot_is_forwarded_for_the_next_relay(self) -> None:
        send = AsyncMock()
        frame = {
            "root": {
                "protocol": "agui_activity_snapshot",
                "event": {
                    "type": "ACTIVITY_SNAPSHOT",
                    "messageId": "sources-t",
                    "activityType": "sources",
                    "content": {"sources": [{"url": "https://a.io/"}]},
                    "replace": True,
                },
            }
        }

        await ModuleToolkit._relay_custom_event(
            SimpleNamespace(callbacks=SimpleNamespace(send_message=send), agui_run=None), frame
        )  # type: ignore[arg-type]

        event = send.await_args.args[0].model_dump(mode="json")["root"]["event"]
        assert (event["messageId"], event["content"]) == ("sources-t", {"sources": [{"url": "https://a.io/"}]})

    async def test_other_activities_and_invalid_sources_are_dropped(self) -> None:
        from digitalkin.mixins.agui_mixin import AgUiRunState

        send = AsyncMock()
        agent = SimpleNamespace(
            callbacks=SimpleNamespace(send_message=send),
            agui_run=AgUiRunState(),
            session=SimpleNamespace(current_ids=dict),
        )
        plan = {
            "root": {"protocol": "agui_activity_snapshot", "event": {"activityType": "PLAN", "content": {"steps": []}}}
        }
        bad = {
            "root": {
                "protocol": "agui_activity_snapshot",
                "event": {"activityType": "sources", "content": {"sources": [{"url": "javascript:alert(1)"}]}},
            }
        }

        await ModuleToolkit._relay_custom_event(agent, plan)  # type: ignore[arg-type]
        await ModuleToolkit._relay_custom_event(agent, bad)  # type: ignore[arg-type]

        send.assert_not_awaited()

    async def test_custom_event_keeps_metadata_but_not_the_tools_subagent_id(self) -> None:
        send = AsyncMock()
        frame = {
            "root": {
                "protocol": "agui_custom",
                "event": {
                    "type": "CUSTOM",
                    "name": "live_view",
                    "value": {"url": "https://x"},
                    "subagentRunId": "tool-inner",
                    "metadata": {"digitalkin": {"name": "tool"}},
                },
            }
        }

        await ModuleToolkit._relay_custom_event(_context(send), frame)

        event = send.await_args.args[0].model_dump(mode="json")["root"]["event"]
        assert "subagentRunId" not in event
        assert event["metadata"] == {"digitalkin": {"name": "tool"}}

    async def test_one_bad_source_does_not_stop_the_others(self) -> None:
        from digitalkin.mixins.agui_mixin import AgUiRunState

        send = AsyncMock()
        agent = SimpleNamespace(
            callbacks=SimpleNamespace(send_message=send),
            agui_run=AgUiRunState(),
            session=SimpleNamespace(current_ids=dict),
        )
        frame = {
            "root": {
                "protocol": "agui_activity_snapshot",
                "event": {
                    "activityType": "sources",
                    "content": {"sources": [{"url": "nope"}, {"url": "https://ok.io/"}]},
                },
            }
        }

        await ModuleToolkit._relay_custom_event(agent, frame)  # type: ignore[arg-type]

        assert list(agent.agui_run.sources[None]) == ["https://ok.io/"]


class TestDisplayLabels:
    """The toolkit labels itself with the setup name and its functions from the schema."""

    @staticmethod
    def _labelled_toolkit() -> ModuleToolkit:
        info = ToolModuleInfo(
            module_id="rag-1",
            module_type=RegistryModuleType.TOOL_MODULE,
            address="localhost",
            port=50051,
            version="1.0.0",
            module_name="ToolRagMethods",
            setup_id="setup-rag",
            tool_name="Document search",
            tools=[
                ToolDefinition(name="search", description="Search", display_name="Search documents"),
                ToolDefinition(name="list_files", description="List"),
            ],
        )

        async def _fn(**_kwargs: object) -> AsyncGenerator[dict, None]:
            yield {}

        context = MagicMock(session=MagicMock(job_id="job_1"))
        context.create_tool_functions.return_value = [(tool, _fn) for tool in info.tools]
        return ModuleToolkit(context, info)

    def test_declared_function_label(self) -> None:
        toolkit = self._labelled_toolkit()
        slug = toolkit._tool_module_info.slug

        assert toolkit.display_labels(f"{slug}__search", {}) == ("Document search", "Search documents")

    def test_undeclared_function_label_is_humanized(self) -> None:
        toolkit = self._labelled_toolkit()
        slug = toolkit._tool_module_info.slug

        assert toolkit.display_labels(f"{slug}__list_files", {}) == ("Document search", "List files")

    def test_title_never_reaches_the_llm(self) -> None:
        toolkit = self._labelled_toolkit()

        for function in toolkit.functions.values():
            assert "title" not in function.to_dict()
            assert "Search documents" not in json.dumps(function.to_dict())


class TestFailureLogging:
    """One tool failure is one SDK warning, and agno's traceback of it is dropped."""

    def test_the_filter_drops_only_an_error_record_of_a_tool_call_error(self) -> None:
        import logging
        import sys

        from digitalkin.community.agno.module_toolkit import ReportedToolFailureFilter

        def record(error: Exception | None, level: int = logging.ERROR) -> logging.LogRecord:
            exc_info = None
            if error is not None:
                try:
                    raise error
                except type(error):
                    exc_info = sys.exc_info()
            return logging.LogRecord("agno", level, __file__, 1, "msg", None, exc_info)

        keep = ReportedToolFailureFilter().filter
        assert keep(record(ToolCallError("reported"))) is False
        assert keep(record(ToolCallError("reported"), logging.WARNING)) is True
        assert keep(record(ValueError("unexpected"))) is True
        assert keep(record(None)) is True

    def test_the_filter_reads_the_handled_error_when_the_record_has_none(self) -> None:
        """An agno ``log_error`` carries no exc_info unless tracebacks are on; the error is the one being handled."""
        import logging

        from digitalkin.community.agno.module_toolkit import ReportedToolFailureFilter

        keep = ReportedToolFailureFilter().filter
        error_record = logging.LogRecord("agno", logging.ERROR, __file__, 1, "msg", None, None)
        error = ToolCallError("reported")
        try:
            raise error
        except ToolCallError:
            assert keep(error_record) is False
        assert keep(error_record) is True

    @pytest.mark.regression
    @pytest.mark.parametrize("tracebacks", [False, True])
    async def test_agno_logs_one_warning_and_no_error_for_a_tool_call_error(
        self, tracebacks: bool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A real agno FunctionCall raising ToolCallError: its warning stays, even with a traceback; its error goes."""
        import logging

        from agno.tools.function import Function, FunctionCall
        from agno.utils import log as agno_log
        from agno.utils.log import agent_logger, set_log_tracebacks

        from digitalkin.community.agno.module_toolkit import ReportedToolFailureFilter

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

    def test_a_failing_call_logs_one_sdk_warning_without_traceback(self, caplog: pytest.LogCaptureFixture) -> None:
        async def fn(**_kwargs: object) -> AsyncGenerator[dict, None]:
            await asyncio.sleep(0)
            raise ToolCallError("[MODULE_FAILED] rate limit")
            yield {}

        toolkit = _toolkit()
        toolkit._timeout = 5
        toolkit._tool_module_info.slug = "slug"
        tool_def = _tool_def()
        tool_def.name = "search"
        wrapper = toolkit._create_tool_wrapper(tool_def, fn)

        with caplog.at_level("WARNING"), pytest.raises(ToolCallError) as exc:
            asyncio.run(wrapper())

        warnings = [r for r in caplog.records if r.levelname == "WARNING"]
        assert len(warnings) == 1
        assert warnings[0].exc_info is None
        assert exc.value.__suppress_context__ is True
        assert "[MODULE_FAILED] rate limit" in json.loads(str(exc.value))["error"]

    def test_toolkit_installs_the_filter_on_every_agno_logger_once(self) -> None:
        from agno.utils.log import agent_logger, team_logger, workflow_logger

        from digitalkin.community.agno.module_toolkit import ReportedToolFailureFilter

        info = ToolModuleInfo(
            module_id="m",
            module_type=RegistryModuleType.TOOL_MODULE,
            address="h",
            port=1,
            version="1",
            module_name="M",
            setup_id="s",
            tools=[ToolDefinition(name="search", description="d")],
        )
        context = MagicMock()
        ModuleToolkit(context, info)
        ModuleToolkit(context, info)
        for agno_logger in (agent_logger, team_logger, workflow_logger):
            assert sum(isinstance(f, ReportedToolFailureFilter) for f in agno_logger.filters) == 1
