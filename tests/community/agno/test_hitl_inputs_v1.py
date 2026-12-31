"""AG-UI 1.0 run input in the HITL runner: what reaches the model, what resumes a pause, what is dropped.

A real agno ``Agent`` runs every turn; only its LLM is scripted (:class:`ScriptedModel`), so each test
reads what the model was actually given. A paused run is kept in a :class:`WireStorage`, so a resume
reads back what crossed the protobuf ``Struct``. Contract: ``docs/agui_events.md`` ("Human in the
loop", attachments: "the SDK never fetches a URL or a file") and the ``AgnoHitlRunner`` docstrings.
"""

from __future__ import annotations

import base64
import binascii
import logging
from typing import Any
from unittest.mock import patch

import pytest
from ag_ui.core import (
    ActivityMessage,
    AssistantMessage,
    AudioPart,
    DataSource,
    DocumentPart,
    FileSource,
    ImagePart,
    ReasoningMessage,
    RunAgentInput,
    TextPart,
    ToolMessage,
    UrlSource,
    UserMessage,
)
from ag_ui.core import (
    Tool as AgUiTool,
)
from agno.agent import Agent
from agno.media import Image
from agno.models.message import Message as AgnoMessage
from agno.models.response import ModelResponse

from digitalkin.community.agno import AguiTools
from digitalkin.community.agno.hitl import HITL_STORAGE_CONFIG, AgnoHitlRunner, HitlEvents
from digitalkin.models.events import RunErrorCode
from tests.community.agno.agno_adapter_events import ScriptedModel, Trace, Wire, WireStorage

pytestmark = [pytest.mark.comp_community]


class Desk:
    """One thread of a real agent: told to ``ask``, its model calls two frontend tools, else it answers ``ok``."""

    PNG = base64.b64encode(b"\x89PNG-bytes").decode()
    JPEG = base64.b64encode(b"\xff\xd8JPEG-bytes").decode()
    TOOLS = (
        AgUiTool(name="ask_form", description="Ask the user", parameters={"type": "object", "properties": {}}),
        AgUiTool(name="pick_date", description="Pick a date", parameters={"type": "object", "properties": {}}),
    )

    def __init__(self) -> None:
        """Start with nothing sent and nothing stored."""
        self.seen: list[list[tuple[str, Any, list[tuple[bytes | None, str | None]]]]] = []
        self.events: list[Any] = []
        self.storage = WireStorage(dict(HITL_STORAGE_CONFIG))
        self.wire = Wire(self.storage)
        agent = Agent(
            id="ada",
            model=ScriptedModel(self._reply),
            tools=AguiTools.make_tools_factory([]),
            cache_callables=False,
            telemetry=False,
        )
        self.runner = AgnoHitlRunner(agent=agent, storage=self.storage)

    def _reply(self, messages: list[AgnoMessage], _tools: list[str]) -> ModelResponse:
        self.seen.append([
            (message.role, message.content, [(image.content, image.mime_type) for image in message.images or []])
            for message in messages
        ])
        if messages[-1].role == "user" and str(messages[-1].content).startswith("ask"):
            return ModelResponse(
                role="assistant",
                tool_calls=[
                    {"id": "call-1", "type": "function", "function": {"name": "ask_form", "arguments": "{}"}},
                    {"id": "call-2", "type": "function", "function": {"name": "pick_date", "arguments": "{}"}},
                ],
            )
        return ModelResponse(role="assistant", content="ok")

    async def send(self, event: Any) -> None:
        """Record one DigitalKin event."""
        self.events.append(event)

    @staticmethod
    def input(*messages: Any, thread_id: str = "t1") -> RunAgentInput:
        """A run input the front sends on ``thread_id``, its run ``r2``, offering both frontend tools.

        Returns:
            The run input.
        """
        return RunAgentInput(
            thread_id=thread_id,
            run_id="r2",
            state={},
            messages=list(messages),
            tools=list(Desk.TOOLS),
            context=[],
            forwarded_props={},
        )

    async def pause(self) -> str:
        """Leave the thread paused on ``call-1`` and ``call-2``, then forget what was seen.

        Returns:
            The paused agno run's id.
        """
        info = await self.runner.run("ask the user", send=self.send, thread_id="t1", agui_tools=list(Desk.TOOLS))
        assert info is not None
        assert info.pending_tool_call_ids == ["call-1", "call-2"]
        self.seen.clear()
        self.events.clear()
        return info.run_id

    def pending(self) -> list[str] | None:
        """The pending calls the backend holds for ``t1``, or None when no pause is stored.

        Returns:
            The pending call ids.
        """
        record = self.storage.stored("paused_runs", "t1")
        return None if record is None else record.pending_tool_call_ids


@pytest.mark.security
class TestContentText:
    """``_content_text``: text parts are joined, inline images decoded under a bound, every other part dropped.

    A dropped part is logged by id, kind, source type, MIME type and length, never by its value: the SDK
    never fetches a ``url`` source and a ``file`` source is a provider handle.
    """

    @staticmethod
    def _dropped(caplog: pytest.LogCaptureFixture) -> list[str]:
        return [record.getMessage() for record in caplog.records if record.name == "digitalkin.community.agno.hitl"]

    @pytest.mark.parametrize(
        ("content", "text"),
        [
            ("hello", "hello"),
            ("", ""),
            ([], ""),
            ([TextPart(text="a"), TextPart(text="b"), TextPart(text="c")], "a b c"),
        ],
        ids=["string", "empty-string", "no-part", "three-text-parts"],
    )
    def test_text(self, content: Any, text: str) -> None:
        images: list[Image] = []

        assert AgnoHitlRunner._content_text("m1", content, images) == text
        assert images == []

    def test_inline_images_reach_the_model_in_order_and_every_other_part_is_logged_without_its_value(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        pdf = base64.b64encode(b"%PDF-1.7").decode()
        content = [
            TextPart(text="look at"),
            ImagePart(
                id="img-url", source=UrlSource(value="http://169.254.169.254/latest/meta-data", mime_type="image/png")
            ),
            ImagePart(id="img-1", source=DataSource(value=Desk.PNG, mime_type="image/png")),
            DocumentPart(id="doc-file", source=FileSource(value="file-abc123", provider="openai")),
            DocumentPart(id="doc-inline", source=DataSource(value=pdf, mime_type="application/pdf")),
            AudioPart(id="audio-inline", source=DataSource(value=pdf, mime_type="audio/wav")),
            ImagePart(id="img-file", source=FileSource(value="file-img-9", mime_type="image/png")),
            ImagePart(id="img-2", source=DataSource(value=Desk.JPEG, mime_type="image/jpeg")),
            TextPart(text="this"),
        ]
        images: list[Image] = []

        with caplog.at_level(logging.INFO, logger="digitalkin.community.agno.hitl"):
            text = AgnoHitlRunner._content_text("m1", content, images)

        assert text == "look at this"
        assert [(image.content, image.mime_type, image.url) for image in images] == [
            (b"\x89PNG-bytes", "image/png", None),
            (b"\xff\xd8JPEG-bytes", "image/jpeg", None),
        ]
        assert self._dropped(caplog) == [
            "message m1: image part img-url (url source, image/png, 39 chars) not passed to the model",
            "message m1: document part doc-file (file source, None, 11 chars) not passed to the model",
            f"message m1: document part doc-inline (data source, application/pdf, {len(pdf)} chars) not passed to the model",
            f"message m1: audio part audio-inline (data source, audio/wav, {len(pdf)} chars) not passed to the model",
            "message m1: image part img-file (file source, image/png, 10 chars) not passed to the model",
        ]

    @pytest.mark.parametrize(("spare", "decoded"), [(0, True), (-1, False)], ids=["at-the-limit", "one-char-over"])
    def test_an_inline_image_over_the_limit_is_dropped_before_decoding(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, spare: int, decoded: bool
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_AGUI_MAX_INLINE_B64_CHARS", str(len(Desk.PNG) + spare))
        images: list[Image] = []
        part = ImagePart(id="img-1", source=DataSource(value=Desk.PNG, mime_type="image/png"))

        with (
            patch("digitalkin.community.agno.hitl.base64.b64decode", wraps=base64.b64decode) as decode,
            caplog.at_level(logging.INFO, logger="digitalkin.community.agno.hitl"),
        ):
            AgnoHitlRunner._content_text("m1", [TextPart(text="a"), part], images)

        assert decode.call_count == int(decoded)
        assert [image.content for image in images] == ([b"\x89PNG-bytes"] if decoded else [])
        assert self._dropped(caplog) == (
            []
            if decoded
            else [
                f"message m1: image part img-1 (data source, image/png, {len(Desk.PNG)} chars) not passed to the model"
            ]
        )

    def test_invalid_base64_is_dropped_and_the_following_image_still_decodes(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        images: list[Image] = []
        content = [
            ImagePart(id="img-bad", source=DataSource(value="not*base64", mime_type="image/png")),
            ImagePart(id="img-ok", source=DataSource(value=Desk.PNG, mime_type="image/png")),
        ]

        with caplog.at_level(logging.INFO, logger="digitalkin.community.agno.hitl"):
            text = AgnoHitlRunner._content_text("m1", content, images)

        assert (text, [image.content for image in images]) == ("", [b"\x89PNG-bytes"])
        reason = self._dropped(caplog)
        assert reason[0].startswith("Inline image img-bad of message m1 is not valid base64: ")
        with pytest.raises(binascii.Error) as raised:
            base64.b64decode("not*base64", validate=True)
        assert reason == [
            f"Inline image img-bad of message m1 is not valid base64: {raised.value}",
            "message m1: image part img-bad (data source, image/png, 10 chars) not passed to the model",
        ]

    def test_without_an_image_list_inline_images_are_dropped(self, caplog: pytest.LogCaptureFixture) -> None:
        """A tool result is text only: its inline image is logged, not decoded."""
        part = ImagePart(id="img-1", source=DataSource(value=Desk.PNG, mime_type="image/png"))

        with caplog.at_level(logging.INFO, logger="digitalkin.community.agno.hitl"):
            assert AgnoHitlRunner._content_text("m1", [TextPart(text="a"), part], None) == "a"

        assert self._dropped(caplog) == [
            f"message m1: image part img-1 (data source, image/png, {len(Desk.PNG)} chars) not passed to the model"
        ]


@pytest.mark.contract
class TestFreshRun:
    """``handle_agui_input`` with no pause: the last user message is the prompt, and nothing else."""

    async def test_only_the_last_user_message_and_its_images_reach_the_model(self) -> None:
        """Reasoning, activity and assistant messages a 1.x front sends back never reach the LLM."""
        desk = Desk()
        data = Desk.input(
            UserMessage(id="u0", content="old question"),
            ReasoningMessage(id="rz", content="secret chain of thought"),
            ActivityMessage(id="sources-r0", activity_type="sources", content={"sources": [{"url": "https://a.io/"}]}),
            AssistantMessage(id="a0", content="old answer"),
            UserMessage(
                id="u1",
                content=[TextPart(text="new"), ImagePart(source=DataSource(value=Desk.PNG, mime_type="image/png"))],
            ),
        )
        given = Image(content=b"first", mime_type="image/jpeg")

        assert await desk.runner.handle_agui_input(data, send=desk.send, images=[given]) is None

        assert desk.seen == [[("user", "new", [(b"first", "image/jpeg"), (b"\x89PNG-bytes", "image/png")])]]
        assert desk.pending() is None

    async def test_an_input_without_a_user_message_runs_nothing(self) -> None:
        desk = Desk()
        data = Desk.input(
            AssistantMessage(id="a0", content="old answer"), ToolMessage(id="tm", tool_call_id="c9", content="x")
        )

        assert await desk.runner.handle_agui_input(data, send=desk.send) is None

        assert (desk.seen, desk.events) == ([], [])

    @pytest.mark.parametrize("with_context", [True, False], ids=["with-a-context", "without"])
    async def test_a_pause_is_announced_to_the_front_only_with_a_context(self, with_context: bool) -> None:
        desk = Desk()

        info = await desk.runner.handle_agui_input(
            Desk.input(UserMessage(id="u1", content="ask the user")),
            send=desk.send,
            context=desk.wire.context if with_context else None,
        )

        assert info is not None
        assert info.pending_tool_call_ids == ["call-1", "call-2"]
        assert desk.pending() == ["call-1", "call-2"]
        assert [{key: value for key, value in event.items() if key != "timestamp"} for event in desk.wire.events] == (
            [
                {
                    "type": "RUN_FINISHED",
                    "threadId": "t1",
                    "runId": info.run_id,
                    "outcome": {"type": "success", "pendingToolCallIds": ["call-1", "call-2"]},
                    "result": {"status": "awaiting_tool_result", "pending_tool_call_ids": ["call-1", "call-2"]},
                }
            ]
            if with_context
            else []
        )


@pytest.mark.lifecycle
class TestResume:
    """``try_resume``: a pause resumes only with every pending result in one input, and is kept until then."""

    async def test_every_pending_result_resumes_the_run_and_clears_the_pause(self) -> None:
        """Results arrive out of call order beside an unknown call; a result's parts are flattened to text."""
        desk = Desk()
        await desk.pause()
        data = Desk.input(
            UserMessage(id="u1", content="ask the user"),
            ToolMessage(id="tm9", tool_call_id="call-9", content="not ours"),
            ToolMessage(id="tm2", tool_call_id="call-2", content="mardi"),
            ToolMessage(
                id="tm1",
                tool_call_id="call-1",
                content=[TextPart(text="22°C"), ImagePart(source=UrlSource(value="https://x.io/map.png"))],
            ),
        )

        assert await desk.runner.try_resume(data, send=desk.send) == (True, None)

        assert desk.seen == [
            [("user", "ask the user", []), ("assistant", None, []), ("tool", "22°C", []), ("tool", "mardi", [])]
        ]
        assert Trace(anonymous=True).rows(desk.events) == [
            ("run_started", "run-1", "thread-1"),
            ("text_start", "M1", None, None),
            ("text", "M1", "ok", None),
            ("text_end", "M1", None),
            ("run_completed", "run-2", "ok"),
        ]
        assert (desk.events[0].run_id, desk.events[0].thread_id) == ("r2", "t1")
        assert desk.pending() is None

    async def test_a_partial_answer_keeps_the_pause_until_a_complete_one(self) -> None:
        desk = Desk()
        await desk.pause()

        partial = await desk.runner.try_resume(
            Desk.input(ToolMessage(id="tm2", tool_call_id="call-2", content="mardi")), send=desk.send
        )

        assert partial == (True, None)
        assert desk.seen == []
        assert Trace().rows(desk.events) == [
            ("run_started", "r2", "t1"),
            (
                "run_error",
                RunErrorCode.TOOL_RESULTS_PARTIAL,
                (
                    "Partial tool results: 1/2 resolved, missing ['call-1']. The agent is paused on 2 frontend "
                    "tool call(s); all pending ToolMessages must be provided in a single RunAgentInput for the run "
                    "to resume. The paused state has been preserved — retry once all tool results are available."
                ),
            ),
        ]
        assert desk.pending() == ["call-1", "call-2"]

        complete = Desk.input(
            ToolMessage(id="tm1", tool_call_id="call-1", content="22°C"),
            ToolMessage(id="tm2", tool_call_id="call-2", content="mardi"),
        )
        assert await desk.runner.try_resume(complete, send=desk.send) == (True, None)
        assert desk.seen[-1][-2:] == [("tool", "22°C", []), ("tool", "mardi", [])]
        assert desk.pending() is None

    @pytest.mark.parametrize(
        ("messages", "thread_id", "kept"),
        [
            (
                [ToolMessage(id="tm9", tool_call_id="call-9", content="x"), UserMessage(id="u2", content="autre")],
                "t1",
                False,
            ),
            ([UserMessage(id="u2", content="autre"), AssistantMessage(id="a2", content="...")], "t1", True),
            ([ToolMessage(id="tm9", tool_call_id="call-9", content="x")], "t1", True),
            ([], "t1", True),
            ([ToolMessage(id="tm1", tool_call_id="call-1", content="x")], "t2", True),
            ([ToolMessage(id="tm1", tool_call_id="call-1", content="x")], "", True),
        ],
        ids=[
            "a-new-user-message-abandons-the-pause",
            "a-user-message-not-last-leaves-it",
            "an-answer-to-another-call-leaves-it",
            "no-message-leaves-it",
            "another-thread-leaves-it",
            "no-thread-leaves-it",
        ],
    )
    async def test_an_input_that_answers_no_pending_call_does_not_resume(
        self, messages: list[Any], thread_id: str, kept: bool
    ) -> None:
        desk = Desk()
        await desk.pause()

        assert await desk.runner.try_resume(Desk.input(*messages, thread_id=thread_id), send=desk.send) == (False, None)

        assert (desk.seen, desk.events) == ([], [])
        assert desk.pending() == (["call-1", "call-2"] if kept else None)

    async def test_a_resume_that_pauses_again_announces_the_next_call(self) -> None:
        """The continued run asks its next question: the front is told, and the stored pause moves to it."""
        desk = Desk()

        def one_question_at_a_time(messages: list[AgnoMessage], _tools: list[str]) -> ModelResponse:
            answered = [message.tool_call_id for message in messages if message.role == "tool"]
            if len(answered) < len(Desk.TOOLS):
                tool_name, call_id = Desk.TOOLS[len(answered)].name, f"call-{len(answered) + 1}"
                return ModelResponse(
                    role="assistant",
                    tool_calls=[
                        {"id": call_id, "type": "function", "function": {"name": tool_name, "arguments": "{}"}}
                    ],
                )
            return ModelResponse(role="assistant", content="ok")

        agent = Agent(
            id="ada",
            model=ScriptedModel(one_question_at_a_time),
            tools=AguiTools.make_tools_factory([]),
            cache_callables=False,
            telemetry=False,
        )
        runner = AgnoHitlRunner(agent=agent, storage=desk.storage)
        question = UserMessage(id="u1", content="book it")

        first = await runner.handle_agui_input(Desk.input(question), send=desk.send, context=desk.wire.context)
        second = await runner.handle_agui_input(
            Desk.input(question, ToolMessage(id="tm1", tool_call_id="call-1", content="blue")),
            send=desk.send,
            context=desk.wire.context,
        )

        assert (first.pending_tool_call_ids if first else None, second.pending_tool_call_ids if second else None) == (
            ["call-1"],
            ["call-2"],
        )
        assert desk.pending() == ["call-2"]
        assert [
            (event["type"], event["outcome"]["pendingToolCallIds"], event["result"])
            for event in desk.wire.events
        ] == [
            ("RUN_FINISHED", ["call-1"], {"status": "awaiting_tool_result", "pending_tool_call_ids": ["call-1"]}),
            ("RUN_FINISHED", ["call-2"], {"status": "awaiting_tool_result", "pending_tool_call_ids": ["call-2"]}),
        ]

    async def test_a_user_message_after_the_results_is_read_after_them(self) -> None:
        """DEV-1113: the user answers in the chat instead of the widget; results are given out of call order."""
        desk = Desk()
        await desk.pause()
        data = Desk.input(
            UserMessage(id="u1", content="ask the user"),
            ToolMessage(id="tm2", tool_call_id="call-2", content='{"cancelled": true}'),
            ToolMessage(id="tm1", tool_call_id="call-1", content="22°C"),
            UserMessage(
                id="u2",
                content=[TextPart(text="autre"), ImagePart(source=DataSource(value=Desk.PNG, mime_type="image/png"))],
            ),
        )

        assert await desk.runner.handle_agui_input(data, send=desk.send) is None

        assert desk.seen == [
            [
                ("user", "ask the user", []),
                ("assistant", None, []),
                ("tool", "22°C", []),
                ("tool", '{"cancelled": true}', []),
                ("user", "autre", [(b"\x89PNG-bytes", "image/png")]),
            ]
        ]
        assert desk.pending() is None

    async def test_the_archetypes_prompt_and_images_replace_the_message_sent_with_the_results(self) -> None:
        """An archetype builds the prompt itself (attached files, documents) and passes it with its images."""
        desk = Desk()
        await desk.pause()
        data = Desk.input(
            ToolMessage(id="tm1", tool_call_id="call-1", content="x"),
            ToolMessage(id="tm2", tool_call_id="call-2", content="y"),
            UserMessage(id="u2", content="autre"),
        )
        given = Image(content=b"first", mime_type="image/jpeg")

        await desk.runner.handle_agui_input(data, send=desk.send, message="autre\n[file: report.pdf]", images=[given])

        assert desk.seen[-1][-3:] == [
            ("tool", "x", []),
            ("tool", "y", []),
            ("user", "autre\n[file: report.pdf]", [(b"first", "image/jpeg")]),
        ]

    @pytest.mark.parametrize("prompt", [None, "SECOND\n[file: report.pdf]"], ids=["inline", "archetype-prompt"])
    async def test_every_user_message_after_the_results_is_read(self, prompt: str | None) -> None:
        """A resume stopped by the user leaves its message in the input, before the next one."""
        desk = Desk()
        await desk.pause()
        data = Desk.input(
            ToolMessage(id="tm1", tool_call_id="call-1", content="x"),
            ToolMessage(id="tm2", tool_call_id="call-2", content="y"),
            UserMessage(
                id="u2",
                content=[TextPart(text="FIRST"), ImagePart(source=DataSource(value=Desk.PNG, mime_type="image/png"))],
            ),
            UserMessage(id="u3", content="SECOND"),
        )

        await desk.runner.handle_agui_input(data, send=desk.send, message=prompt)

        assert desk.seen[-1][-3:] == [
            ("tool", "x", []),
            ("tool", "y", []),
            ("user", f"FIRST\n\n{prompt or 'SECOND'}", [(b"\x89PNG-bytes", "image/png")]),
        ]

    async def test_a_user_message_before_the_results_is_not_a_new_one(self) -> None:
        """The archetype passes the last user message as its prompt on every input: it was already answered."""
        desk = Desk()
        await desk.pause()
        data = Desk.input(
            UserMessage(id="u1", content="ask the user"),
            ToolMessage(id="tm1", tool_call_id="call-1", content="x"),
            ToolMessage(id="tm2", tool_call_id="call-2", content="y"),
        )

        await desk.runner.handle_agui_input(data, send=desk.send, message="ask the user")

        assert [role for role, _, _ in desk.seen[-1]] == ["user", "assistant", "tool", "tool"]

    async def test_a_message_the_paused_turn_cannot_take_is_dropped_and_logged_by_size(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A result is missing, so agno refuses the continue; the message's text never reaches the log."""
        desk = Desk()
        await desk.pause()

        with (
            caplog.at_level(logging.WARNING, logger="digitalkin.community.agno.hitl"),
            pytest.raises(ValueError, match="pick_date requires external execution"),
        ):
            await desk.runner.continue_paused_run(
                thread_id="t1", tool_results={"call-1": "x"}, send=desk.send, user_message="ORNITHORYNQUE-47"
            )

        assert [record.getMessage() for record in caplog.records if "HITL-RESUME-USER-MESSAGE" in record.msg] == [
            "[VALIDATE HITL-RESUME-USER-MESSAGE] thread_id=t1 user message (16 chars) dropped, the paused turn's tool calls "
            "['call-1', 'call-2'] are not all answered here (['call-1'])"
        ]
        assert "ORNITHORYNQUE-47" not in caplog.text

    async def test_a_new_message_after_a_pause_runs_fresh_with_that_message(self) -> None:
        desk = Desk()
        await desk.pause()

        result = await desk.runner.handle_agui_input(
            Desk.input(UserMessage(id="u1", content="ask the user"), UserMessage(id="u2", content="autre chose")),
            send=desk.send,
        )

        assert result is None
        assert desk.seen == [[("user", "autre chose", [])]]
        assert desk.pending() is None


@pytest.mark.wire
class TestAgnoMessagesToAgUi:
    """``agno_messages_to_agui``: the model's messages at pause time, reshaped for the front's snapshot."""

    def test_messages_are_reshaped_and_every_dropped_item_is_logged_with_its_content(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        messages = [
            AgnoMessage(id="s1", role="system", content="sys"),
            AgnoMessage(id="d1", role="developer", content="dev"),
            AgnoMessage(
                id="u1",
                role="user",
                content=[
                    {"type": "text", "text": "hello"},
                    {"type": "image_url", "image_url": {"url": "https://x.io/a.png"}},
                    {"type": "text", "text": "world"},
                ],
            ),
            AgnoMessage(id="u2", role="user", content=None),
            AgnoMessage(
                id="a1",
                role="assistant",
                content=None,
                tool_calls=[
                    {"id": "c0", "function": {"arguments": "{}"}},
                    {"id": "c1", "function": {"name": "ask", "arguments": {"q": 1}}},
                    {"function": {"name": "orphan", "arguments": "{}"}},
                    {"id": "c2", "function": "ask"},
                    {"id": "c3", "function": {"name": "pick", "arguments": None}},
                    {"id": "c4", "function": {"name": "show", "arguments": '{"a": 2}'}},
                ],
            ),
            AgnoMessage(id="a2", role="assistant", content="plain answer"),
            AgnoMessage(id="t1", role="tool", tool_call_id="c1", content=[{"type": "text", "text": "ok"}]),
            AgnoMessage(id="t2", role="tool", content="lost"),
            AgnoMessage(id="t3", role="tool", tool_call_id="c3", content=None),
        ]

        with caplog.at_level(logging.INFO, logger="digitalkin.community.agno.hitl"):
            converted = HitlEvents.agno_messages_to_agui(messages)

        assert [message.model_dump(exclude_none=True) for message in converted] == [
            {"id": "u1", "role": "user", "content": "hello world"},
            {"id": "u2", "role": "user", "content": ""},
            {
                "id": "a1",
                "role": "assistant",
                "tool_calls": [
                    {"id": "c1", "type": "function", "function": {"name": "ask", "arguments": '{"q": 1}'}},
                    {"id": "c3", "type": "function", "function": {"name": "pick", "arguments": "{}"}},
                    {"id": "c4", "type": "function", "function": {"name": "show", "arguments": '{"a": 2}'}},
                ],
            },
            {"id": "a2", "role": "assistant", "content": "plain answer"},
            {"id": "t1", "role": "tool", "content": "ok", "tool_call_id": "c1"},
            {"id": "t3", "role": "tool", "content": "", "tool_call_id": "c3"},
        ]
        assert [
            record.getMessage() for record in caplog.records if record.name == "digitalkin.community.agno.hitl"
        ] == [
            "agno message u1 (user): non-text part not converted: {'type': 'image_url', 'image_url': {'url': 'https://x.io/a.png'}}",
            "Dropped agno tool call without id or function name on a1: {'id': 'c0', 'function': {'arguments': '{}'}}",
            "Dropped agno tool call without id or function name on a1: {'function': {'name': 'orphan', 'arguments': '{}'}}",
            "Dropped agno tool call without id or function name on a1: {'id': 'c2', 'function': 'ask'}",
            "Dropped agno tool message t2 without tool_call_id: 'lost'",
        ]

    async def test_a_pause_hands_the_front_its_messages_and_a_snapshot_carries_them(self) -> None:
        """``PauseInfo.new_messages`` is what a module may send as ``MESSAGES_SNAPSHOT``; an empty list sends nothing."""
        desk = Desk()
        info = await desk.runner.run("ask the user", send=desk.send, thread_id="t1", agui_tools=list(Desk.TOOLS))
        assert info is not None

        await HitlEvents.emit_messages_snapshot(desk.wire.context, [])
        await HitlEvents.emit_messages_snapshot(desk.wire.context, info.new_messages)

        calls = [
            {"id": "call-1", "type": "function", "function": {"name": "ask_form", "arguments": "{}"}},
            {"id": "call-2", "type": "function", "function": {"name": "pick_date", "arguments": "{}"}},
        ]
        assert [
            {key: value for key, value in message.model_dump(exclude_none=True).items() if key != "id"}
            for message in info.new_messages
        ] == [{"role": "user", "content": "ask the user"}, {"role": "assistant", "tool_calls": calls}]
        (frame,) = desk.wire.events
        assert frame["type"] == "MESSAGES_SNAPSHOT"
        assert [{key: value for key, value in message.items() if key != "id"} for message in frame["messages"]] == [
            {"role": "user", "content": "ask the user"},
            {"role": "assistant", "toolCalls": calls},
        ]
        assert [message["id"] for message in frame["messages"]] == [message.id for message in info.new_messages]
