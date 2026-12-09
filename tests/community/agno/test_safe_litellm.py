"""Tests for SafeLiteLLM — empty content must never reach litellm's Anthropic sanitizer."""

import asyncio
import contextlib
import json
import logging
from collections.abc import AsyncIterator, Iterator
from types import SimpleNamespace

import httpx
import litellm
import openai
import pytest
from agno.exceptions import RunCancelledException
from agno.media import Image
from agno.metrics import MessageMetrics
from agno.models.litellm import LiteLLM
from agno.models.message import Message
from litellm.exceptions import MidStreamFallbackError
from litellm.litellm_core_utils.prompt_templates.factory import anthropic_messages_pt

from digitalkin.community.agno.safe_litellm import ModelCallError, SafeLiteLLM
from digitalkin.models.events import ModelInfo

EMPTY_RESPONSE_NOTICE = SafeLiteLLM.empty_response_notice

PLACEHOLDER = "[System: Empty message content sanitised"


def _tool_call(call_id: str = "call_1") -> dict:
    return {"id": call_id, "type": "function", "function": {"name": "get_weather", "arguments": "{}"}}


def _conversation() -> list[Message]:
    """A tool-use turn as Agno produces it: assistant tool-call messages carry content=None."""
    return [
        Message(role="user", content="What is the weather in Paris?"),
        Message(role="assistant", content=None, tool_calls=[_tool_call()]),
        Message(role="tool", content="Sunny, 22C", tool_call_id="call_1", name="get_weather"),
        Message(role="assistant", content="It is sunny in Paris."),
    ]


def _safe_model() -> SafeLiteLLM:
    return SafeLiteLLM(id="claude-sonnet-4-6", append_trailing_user_message=False)


def _stock_model() -> LiteLLM:
    return LiteLLM(id="claude-sonnet-4-6", append_trailing_user_message=False)


class TestSafeLiteLLMFormatMessages:
    def test_assistant_tool_call_message_has_no_content_key(self) -> None:
        formatted = _safe_model()._format_messages(_conversation())

        tool_call_msgs = [m for m in formatted if m["role"] == "assistant" and m.get("tool_calls")]
        assert len(tool_call_msgs) == 1
        assert "content" not in tool_call_msgs[0]
        assert tool_call_msgs[0]["tool_calls"][0]["id"] == "call_1"

    def test_no_empty_string_content_in_output(self) -> None:
        messages = [*_conversation(), Message(role="assistant", content="   "), Message(role="user", content="")]

        formatted = _safe_model()._format_messages(messages)

        for msg in formatted:
            content = msg.get("content")
            if isinstance(content, str):
                assert content.strip(), f"empty string content leaked: {msg}"
            if isinstance(content, list):
                for block in content:
                    if isinstance(block, dict) and block.get("type") == "text":
                        assert block["text"].strip(), f"empty text block leaked: {msg}"

    def test_empty_messages_without_tool_calls_are_dropped(self) -> None:
        messages = [
            Message(role="user", content="hi"),
            Message(role="assistant", content=""),
            Message(role="user", content="   "),
        ]

        formatted = _safe_model()._format_messages(messages)

        assert formatted == [{"role": "user", "content": "hi"}]

    def test_tool_messages_left_intact_even_when_empty(self) -> None:
        messages = [
            Message(role="user", content="hi"),
            Message(role="assistant", content=None, tool_calls=[_tool_call()]),
            Message(role="tool", content="", tool_call_id="call_1", name="get_weather"),
        ]

        formatted = _safe_model()._format_messages(messages)

        tool_msgs = [m for m in formatted if m["role"] == "tool"]
        assert len(tool_msgs) == 1
        assert tool_msgs[0]["content"] == ""  # ruff: ignore[compare-to-empty-string] - "" exactly, not None
        assert tool_msgs[0]["tool_call_id"] == "call_1"

    def test_stock_litellm_emits_empty_content_for_tool_call_turns(self) -> None:
        """Regression canary: agno serializes content=None as "" (agno/models/litellm/chat.py)."""
        formatted = _stock_model()._format_messages(_conversation())

        tool_call_msgs = [m for m in formatted if m["role"] == "assistant" and m.get("tool_calls")]
        assert tool_call_msgs[0]["content"] == ""  # ruff: ignore[compare-to-empty-string] - "" exactly, not None


class TestStripEmptyContentListBlocks:
    def test_empty_text_blocks_removed(self) -> None:
        msg = {
            "role": "user",
            "content": [{"type": "text", "text": ""}, {"type": "text", "text": "keep me"}],
        }

        result = _safe_model()._strip_empty_content(msg)

        assert result == {"role": "user", "content": [{"type": "text", "text": "keep me"}]}

    def test_emptied_list_with_tool_calls_removes_content_key(self) -> None:
        msg = {"role": "assistant", "content": [{"type": "text", "text": "   "}], "tool_calls": [_tool_call()]}

        result = _safe_model()._strip_empty_content(msg)

        assert result is not None
        assert "content" not in result
        assert result["tool_calls"]

    def test_emptied_list_without_tool_calls_drops_message(self) -> None:
        msg = {"role": "assistant", "content": [{"type": "text", "text": ""}]}

        assert _safe_model()._strip_empty_content(msg) is None

    def test_non_text_blocks_preserved(self) -> None:
        image_block = {"type": "image_url", "image_url": {"url": "https://example.com/x.png"}}
        msg = {"role": "user", "content": [{"type": "text", "text": ""}, image_block]}

        result = _safe_model()._strip_empty_content(msg)

        assert result == {"role": "user", "content": [image_block]}


class TestAnthropicPayload:
    def test_placeholder_absent_from_final_payload_with_safe_model(self) -> None:
        formatted = _safe_model()._format_messages(_conversation())

        payload = anthropic_messages_pt(formatted, model="claude-sonnet-4-6", llm_provider="anthropic")

        assert PLACEHOLDER not in json.dumps(payload)

    def test_stock_model_empty_assistant_content_is_dropped_by_litellm(self, caplog: pytest.LogCaptureFixture) -> None:
        """Litellm >= 1.111 drops the empty assistant text itself (older releases injected the placeholder).

        litellm's sanitizer logs the role of every message it touches on the "LiteLLM" verbose logger.
        """
        formatted = _stock_model()._format_messages(_conversation())

        with caplog.at_level(logging.DEBUG, logger="LiteLLM"):
            payload = anthropic_messages_pt(formatted, model="claude-sonnet-4-6", llm_provider="anthropic")

        assert PLACEHOLDER not in json.dumps(payload)
        assert "Dropped empty text content in assistant message" in caplog.text
        assert "Dropped empty text content in user message" not in caplog.text


class TestTemperatureGate:
    def test_claude_5_family_is_detected(self) -> None:
        assert SafeLiteLLM.supports_temperature("claude-sonnet-5") is False
        assert SafeLiteLLM.supports_temperature("claude-opus-5") is False
        assert SafeLiteLLM.supports_temperature("claude-haiku-5.1") is False
        assert SafeLiteLLM.supports_temperature("claude-haiku-4.5") is True
        assert SafeLiteLLM.supports_temperature("gpt-5") is True

    def test_request_omits_temperature_when_disabled(self) -> None:
        model = SafeLiteLLM(id="claude-sonnet-5", send_temperature=False)
        assert "temperature" not in model.get_request_params()

    def test_request_keeps_temperature_by_default(self) -> None:
        model = SafeLiteLLM(id="gpt-5", temperature=0.3)
        assert model.get_request_params()["temperature"] == pytest.approx(0.3)


CACHE = {"type": "ephemeral"}


def _cached_model() -> SafeLiteLLM:
    return SafeLiteLLM(id="claude-sonnet-5", append_trailing_user_message=False, enable_prompt_caching=True)


class TestPromptCaching:
    @pytest.mark.parametrize(
        ("model_id", "marked"),
        [
            ("claude-sonnet-5", True),
            ("claude-haiku-4.5", True),
            ("claude-opus-5.5-eu", True),
            # LiteLLM turns the system prompt + tools markers into a Vertex cachedContent; the newest message's is ignored.
            ("gemini-3.8-flash", True),
            ("gemini-3.7-flash-reasoning-high", True),
            ("gemini-3-1-pro", True),
            # Vertex answers 400 "does not support explicit context caching".
            ("gemini-4-argon", False),
            ("gemini-4-neon-eu", False),
            ("gemini-2.5-pro", False),
            ("gpt-5", False),
        ],
    )
    def test_model_family_detection(self, model_id: str, marked: bool) -> None:
        assert SafeLiteLLM.uses_cache_markers(model_id) is marked

    def test_system_prompt_gets_a_breakpoint(self) -> None:
        messages = [Message(role="system", content="You are a kin."), *_conversation()]
        formatted = _cached_model()._format_messages(messages)
        assert formatted[0]["role"] == "system"
        assert formatted[0]["content"] == [{"type": "text", "text": "You are a kin.", "cache_control": CACHE}]

    def test_last_tool_result_gets_a_breakpoint(self) -> None:
        messages = _conversation()[:3]  # ends on the tool result
        formatted = _cached_model()._format_messages(messages)
        assert formatted[-1]["role"] == "tool"
        assert formatted[-1]["cache_control"] == CACHE
        assert all("cache_control" not in m for m in formatted[:-1])

    def test_last_user_message_gets_a_breakpoint(self) -> None:
        formatted = _cached_model()._format_messages([Message(role="user", content="hi")])
        assert formatted[-1]["content"] == [{"type": "text", "text": "hi", "cache_control": CACHE}]

    def test_last_tool_definition_gets_a_breakpoint(self) -> None:
        tools = [
            {"type": "function", "function": {"name": "a", "parameters": {}}},
            {"type": "function", "function": {"name": "b", "parameters": {}}},
        ]
        params = _cached_model().get_request_params(tools=tools)
        assert "cache_control" not in params["tools"][0]
        assert params["tools"][1]["cache_control"] == CACHE
        assert "cache_control" not in tools[1], "caller's tool list must not be mutated"

    def test_disabled_by_default(self) -> None:
        formatted = _safe_model()._format_messages([Message(role="system", content="x"), *_conversation()])
        assert formatted[0]["content"] == "x"
        assert all("cache_control" not in m for m in formatted)


class TestToolResultCap:
    def _model(self, **kwargs: object) -> SafeLiteLLM:
        return SafeLiteLLM(
            id="claude-sonnet-4-6", append_trailing_user_message=False, max_tool_result_chars=50, **kwargs
        )

    def _tool_turn(self, size: int) -> list[Message]:
        return [
            *_conversation()[:2],
            Message(role="tool", content="x" * size, tool_call_id="call_1", name="get_weather"),
        ]

    def test_oversized_tool_result_is_cut_with_a_note(self) -> None:
        formatted = self._model()._format_messages(self._tool_turn(500))
        content = formatted[-1]["content"]
        assert content.startswith("x" * 50)
        assert "x" * 51 not in content
        assert "truncated" in content
        assert "50 of 500" in content

    def test_tool_result_under_the_cap_is_untouched(self) -> None:
        formatted = self._model()._format_messages(self._tool_turn(50))
        assert formatted[-1]["content"] == "x" * 50

    def test_user_content_is_never_capped(self) -> None:
        formatted = self._model()._format_messages([Message(role="user", content="y" * 500)])
        assert formatted[-1]["content"] == "y" * 500

    def test_cap_applies_before_the_cache_breakpoint(self) -> None:
        formatted = self._model(enable_prompt_caching=True)._format_messages(self._tool_turn(500))
        assert formatted[-1]["cache_control"] == CACHE
        assert "truncated" in formatted[-1]["content"]


class TestContextWindowTrim:
    """The trim must see string system content: litellm's trimmer cannot read cache-marked blocks."""

    @pytest.fixture
    def tiny_window(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import litellm

        # litellm's trimmer reads ``max_tokens`` even when ``max_input_tokens`` is set, and the cost
        # map it downloads at import may lack the key: pin both so the test owns the window.
        spec = {**litellm.model_cost.get("claude-sonnet-4-6", {}), "max_input_tokens": 400, "max_tokens": 400}
        monkeypatch.setitem(litellm.model_cost, "claude-sonnet-4-6", spec)

    @staticmethod
    def _cached_tiny_model() -> SafeLiteLLM:
        return SafeLiteLLM(id="claude-sonnet-4-6", append_trailing_user_message=False, enable_prompt_caching=True)

    @staticmethod
    def _long_conversation() -> list[Message]:
        turns = [
            Message(role="user" if i % 2 == 0 else "assistant", content=f"turn {i} " + "word " * 100) for i in range(20)
        ]
        return [Message(role="system", content="You are a kin."), *turns]

    @pytest.mark.usefixtures("tiny_window")
    def test_oldest_turns_are_dropped_to_fit(self) -> None:
        formatted = _safe_model()._format_messages(self._long_conversation())
        assert len(formatted) < 21
        assert formatted[0]["role"] == "system"
        assert formatted[-1]["content"].startswith("turn 19")

    @pytest.mark.usefixtures("tiny_window")
    def test_trim_runs_before_cache_marking(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level(logging.ERROR, logger="LiteLLM"):
            formatted = self._cached_tiny_model()._format_messages(self._long_conversation())
        assert "token trimming" not in caplog.text
        assert len(formatted) < 21
        assert formatted[0]["content"][-1]["cache_control"] == CACHE

    @pytest.mark.usefixtures("tiny_window")
    def test_stock_trimmer_gives_up_on_cache_marked_system_blocks(self, caplog: pytest.LogCaptureFixture) -> None:
        """The production failure: trimming after marking logs an error and changes nothing."""
        from litellm.utils import trim_messages

        plain = _stock_model()._format_messages(self._long_conversation())
        marked = self._cached_tiny_model()._mark_cache_breakpoints(plain)
        with caplog.at_level(logging.ERROR, logger="LiteLLM"):
            untouched = trim_messages(marked, "claude-sonnet-4-6", max_tokens=300)
        assert "token trimming" in caplog.text
        assert len(untouched) == len(marked)

    def test_window_falls_back_to_max_tokens(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A map entry without `max_input_tokens` still bounds the prompt, as litellm's lookup did."""
        import litellm

        spec = {k: v for k, v in litellm.model_cost["claude-sonnet-4-6"].items() if k != "max_input_tokens"}
        monkeypatch.setitem(litellm.model_cost, "claude-sonnet-4-6", {**spec, "max_tokens": 400})
        assert len(_safe_model()._format_messages(self._long_conversation())) < 21

    def test_unknown_model_is_left_untouched(self) -> None:
        model = SafeLiteLLM(id="not-in-the-map", append_trailing_user_message=False)
        assert len(model._format_messages(self._long_conversation())) == 21


class TestCancelToken:
    @pytest.mark.asyncio
    async def test_ainvoke_refuses_after_cancel(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import asyncio

        from agno.exceptions import RunCancelledException

        event = asyncio.Event()
        event.set()
        model = SafeLiteLLM(id="claude-sonnet-5", cancel_event=event)
        monkeypatch.setattr(model, "get_client", lambda: pytest.fail("client must not be called"))
        with pytest.raises(RunCancelledException):
            await model.ainvoke(
                messages=[Message(role="user", content="hi")], assistant_message=Message(role="assistant")
            )

    @pytest.mark.asyncio
    async def test_ainvoke_stream_refuses_after_cancel(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import asyncio

        from agno.exceptions import RunCancelledException

        event = asyncio.Event()
        event.set()
        model = SafeLiteLLM(id="claude-sonnet-5", cancel_event=event)
        monkeypatch.setattr(model, "get_client", lambda: pytest.fail("client must not be called"))
        with pytest.raises(RunCancelledException):
            async for _ in model.ainvoke_stream(
                messages=[Message(role="user", content="hi")], assistant_message=Message(role="assistant")
            ):
                pass


class TestHistoryAlignment:
    @staticmethod
    def _history(*messages: Message) -> list[Message]:
        for msg in messages:
            msg.from_history = True
        return list(messages)

    def test_history_starting_mid_tool_loop_gets_the_note_and_keeps_every_message(self) -> None:
        history = self._history(
            Message(role="assistant", content=None, tool_calls=[_tool_call("call_0")]),
            Message(role="tool", content="old", tool_call_id="call_0", name="get_weather"),
            Message(role="assistant", content="Old answer."),
            *_conversation(),
        )
        messages = [Message(role="system", content="sys"), *history, Message(role="user", content="And Lyon?")]

        formatted = _safe_model()._format_messages(messages)

        assert [m["role"] for m in formatted] == [
            "system", "user", "assistant", "tool", "assistant", "user", "assistant", "tool", "assistant", "user",
        ]  # fmt: skip
        assert formatted[1]["content"].startswith("[Earlier messages of this conversation were omitted")
        assert formatted[4]["content"] == "Old answer."
        assert len(messages) == 9, "the note must not leak into the persisted run"

    def test_history_starting_on_the_media_follow_up_gets_the_note(self) -> None:
        history = self._history(
            Message(role="user", content="The tool call above generated the attached media."),
            Message(role="assistant", content="Here is the chart."),
        )
        formatted = _safe_model()._format_messages([*history, Message(role="user", content="Lyon?")])

        assert formatted[0]["content"].startswith("[Earlier messages")
        assert formatted[1]["content"] == "The tool call above generated the attached media."

    def test_history_starting_on_a_user_turn_is_untouched(self) -> None:
        messages = [*self._history(*_conversation()), Message(role="user", content="And Lyon?")]

        formatted = _safe_model()._format_messages(messages)

        assert formatted[0] == {"role": "user", "content": "What is the weather in Paris?"}
        assert len(formatted) == 5

    def test_messages_without_history_are_untouched(self) -> None:
        messages = [Message(role="assistant", content=None, tool_calls=[_tool_call()]), *_conversation()[2:]]

        formatted = _safe_model()._format_messages(messages)

        assert [m["role"] for m in formatted] == ["assistant", "tool", "assistant"]


class _Ns(SimpleNamespace):
    """A litellm message/delta stand-in: litellm's objects expose a dict-like ``get``."""

    def get(self, key: str, default: object = None) -> object:
        return self.__dict__.get(key, default)


def _completion(content: str | None, tool_calls: list | None = None) -> SimpleNamespace:
    message = _Ns(content=content, tool_calls=tool_calls)
    return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason="stop")], usage=None)


def _chunks(*contents: str | None) -> list[SimpleNamespace]:
    return [
        SimpleNamespace(
            choices=[SimpleNamespace(delta=_Ns(content=c, tool_calls=None), finish_reason=None)], usage=None
        )
        for c in contents
    ]


class _FakeClient:
    """Stands in for litellm: replays one scripted reply per call and records each request.

    A scripted reply that is an exception is raised at ``acompletion`` time, after the request is
    recorded: the proxy rejects a request before streaming anything.
    """

    def __init__(self, *replies: object) -> None:
        self.replies = list(replies)
        self.requests: list[list[dict]] = []

    async def acompletion(self, **kwargs: object) -> object:
        self.requests.append(kwargs["messages"])  # type: ignore[arg-type]
        reply = self.replies.pop(0)
        if isinstance(reply, BaseException):
            raise reply
        if not kwargs.get("stream"):
            return reply

        async def stream() -> AsyncIterator[object]:  # ruff: ignore[unused-async] - an async generator
            for chunk in reply:  # type: ignore[attr-defined]
                yield chunk

        return stream()


def _model_with(client: _FakeClient, **kwargs: object) -> SafeLiteLLM:
    model = SafeLiteLLM(id="gpt-5", append_trailing_user_message=False, **kwargs)
    model.get_client = lambda: client  # type: ignore[method-assign]
    return model


def _last_text(request: list[dict]) -> str:
    content = request[-1]["content"]
    return content if isinstance(content, str) else content[-1]["text"]


class TestEmptyReplyRecovery:
    @pytest.mark.asyncio
    async def test_non_empty_reply_is_not_retried(self) -> None:
        client = _FakeClient(_completion("Hello"))

        response = await _model_with(client).ainvoke([Message(role="user", content="hi")], Message(role="assistant"))

        assert response.content == "Hello"
        assert len(client.requests) == 1

    @pytest.mark.asyncio
    async def test_tool_call_reply_is_not_empty(self) -> None:
        call = SimpleNamespace(id="call_1", function=SimpleNamespace(name="get_weather", arguments="{}"))
        client = _FakeClient(_completion(None, [call]))

        response = await _model_with(client).ainvoke([Message(role="user", content="hi")], Message(role="assistant"))

        assert response.tool_calls
        assert len(client.requests) == 1

    @pytest.mark.asyncio
    async def test_empty_reply_is_retried_with_a_continuation_prompt(self) -> None:
        client = _FakeClient(_completion("  "), _completion("Recovered"))
        messages = [Message(role="user", content="hi")]

        response = await _model_with(client).ainvoke(messages, Message(role="assistant"))

        assert response.content == "Recovered"
        assert _last_text(client.requests[1]) == "Please continue."
        assert len(messages) == 1, "the continuation prompt must not leak into the persisted run"

    @pytest.mark.asyncio
    async def test_notice_replaces_a_reply_empty_twice(self) -> None:
        client = _FakeClient(_completion(None), _completion(""))

        response = await _model_with(client).ainvoke([Message(role="user", content="hi")], Message(role="assistant"))

        assert response.content == EMPTY_RESPONSE_NOTICE
        assert len(client.requests) == 2

    @pytest.mark.asyncio
    async def test_structured_output_never_gets_the_notice(self) -> None:
        client = _FakeClient(_completion(None), _completion(None))

        response = await _model_with(client).ainvoke(
            [Message(role="user", content="hi")], Message(role="assistant"), response_format={"type": "json_object"}
        )

        assert response.content is None

    @pytest.mark.asyncio
    async def test_notice_can_be_disabled(self) -> None:
        client = _FakeClient(_completion(None), _completion(None))

        response = await _model_with(client, empty_response_notice=None).ainvoke(
            [Message(role="user", content="hi")], Message(role="assistant")
        )

        assert response.content is None

    @pytest.mark.asyncio
    async def test_stream_with_text_is_not_retried(self) -> None:
        client = _FakeClient(_chunks("Hel", "lo"))

        chunks = [
            c
            async for c in _model_with(client).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            )
        ]

        assert "".join(c.content or "" for c in chunks) == "Hello"
        assert len(client.requests) == 1

    @pytest.mark.asyncio
    async def test_empty_stream_is_retried_with_a_continuation_prompt(self) -> None:
        client = _FakeClient(_chunks(None, ""), _chunks("Recovered"))

        chunks = [
            c
            async for c in _model_with(client).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            )
        ]

        assert "".join(c.content or "" for c in chunks) == "Recovered"
        assert _last_text(client.requests[1]) == "Please continue."

    @pytest.mark.asyncio
    async def test_stream_empty_twice_ends_with_the_notice(self) -> None:
        client = _FakeClient(_chunks(None), _chunks(" "))

        chunks = [
            c
            async for c in _model_with(client).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            )
        ]

        assert chunks[-1].content == EMPTY_RESPONSE_NOTICE
        assert len(client.requests) == 2

    @pytest.mark.asyncio
    async def test_retry_is_refused_once_cancelled(self) -> None:
        import asyncio

        from agno.exceptions import RunCancelledException

        event = asyncio.Event()
        client = _FakeClient(_completion(None))
        model = _model_with(client, cancel_event=event)
        original = client.acompletion

        async def cancel_after_first(**kwargs: object) -> object:
            reply = await original(**kwargs)
            event.set()
            return reply

        client.acompletion = cancel_after_first  # type: ignore[method-assign]

        with pytest.raises(RunCancelledException):
            await model.ainvoke([Message(role="user", content="hi")], Message(role="assistant"))
        assert len(client.requests) == 1


_MEDIA_FOLLOW_UP_TEXT = "The tool call above generated the attached media."


def _image_rejection() -> litellm.BadRequestError:
    """The error the proxy raised in production for an undecodable figure."""
    return litellm.BadRequestError(
        message=(
            "Vertex_ai_betaException BadRequestError - Failed to decode image data. "
            "Please make sure the image is valid."
        ),
        model="gemini-3.7-flash-reasoning-high",
        llm_provider="litellm_proxy",
    )


def _media_turn() -> list[Message]:
    """A tool call whose result carried two figures, as Agno builds it."""
    return [
        Message(role="user", content="Read the paper"),
        Message(role="assistant", content=None, tool_calls=[_tool_call()]),
        Message(role="tool", content="# Paper text", tool_call_id="call_1", name="get_weather"),
        Message(
            role="user",
            content=_MEDIA_FOLLOW_UP_TEXT,
            images=[Image(url="https://x.test/fig1.png"), Image(url="https://x.test/fig2.png")],
        ),
    ]


def _image_parts(request: list[dict]) -> int:
    return sum(
        1
        for msg in request
        if isinstance(msg.get("content"), list)
        for part in msg["content"]
        if isinstance(part, dict) and part.get("type") == "image_url"
    )


def _all_text(request: list[dict]) -> str:
    texts: list[str] = []
    for msg in request:
        content = msg.get("content")
        if isinstance(content, str):
            texts.append(content)
        elif isinstance(content, list):
            texts.extend(p["text"] for p in content if isinstance(p, dict) and p.get("type") == "text")
    return "\n".join(texts)


def _mixed_turn() -> list[Message]:
    """A user message with one image by URL (an attachment) and one inline (a view_image result)."""
    return [
        Message(
            role="user",
            content="What do these show?",
            images=[Image(url="http://localhost:3000/v1/files/f1"), Image(content=b"\x89PNG", format="png")],
        )
    ]


class TestUnfetchableImageUrls:
    """A provider that cannot fetch an image URL costs only the URL images, inline ones are kept."""

    @pytest.mark.asyncio
    async def test_an_unfetchable_url_drops_only_the_url_images(self) -> None:
        rejection = litellm.BadRequestError(
            message="Unable to fetch image from URL after 3 attempts. url=http://localhost:3000/v1/files/f1",
            model="gemini-4-argon",
            llm_provider="litellm_proxy",
        )
        client = _FakeClient(rejection, _completion("Done"), _completion("Again"))
        model = _model_with(client)

        response = await model.ainvoke(_mixed_turn(), Message(role="assistant"))

        assert response.content == "Done"
        assert (model.drop_image_urls, model.drop_images) == (True, False)
        assert _image_parts(client.requests[1]) == 1, "the inline image is still sent"
        assert "[1 image(s) removed from this message" in _all_text(client.requests[1])

        await model.ainvoke(_mixed_turn(), Message(role="assistant"))
        assert _image_parts(client.requests[2]) == 1, "later requests keep the inline image too"

    @pytest.mark.asyncio
    async def test_a_proxy_500_blaming_an_image_is_retried(self) -> None:
        """Regression: a blocked image URL came back as a 500 and failed the run."""
        rejection = litellm.APIConnectionError(
            message="Error code: 500 - URL targets a blocked address (127.0.0.1)",
            model="gpt-6.1-sol",
            llm_provider="litellm_proxy",
        )
        client = _FakeClient(rejection, _completion("Done"))
        model = _model_with(client)

        response = await model.ainvoke(_mixed_turn(), Message(role="assistant"))

        assert response.content == "Done"
        assert model.drop_image_urls is True
        assert _image_parts(client.requests[1]) == 1

    @pytest.mark.asyncio
    async def test_a_500_unrelated_to_images_is_raised(self) -> None:
        """Resent once unchanged as a transient failure, with the images, then raised."""
        failure = litellm.APIConnectionError(message="Error code: 500 - upstream error", model="m", llm_provider="p")
        client = _FakeClient(failure, failure)
        model = _model_with(client, delay_between_retries=0)

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.APIConnectionError)):
            await model.ainvoke(_mixed_turn(), Message(role="assistant"))
        assert len(client.requests) == 2
        assert (model.drop_image_urls, model.drop_images) == (False, False)


class TestImageRejectionFallback:
    @pytest.mark.asyncio
    async def test_image_rejection_is_retried_without_images(self) -> None:
        client = _FakeClient(_image_rejection(), _completion("Done"))
        model = _model_with(client)

        response = await model.ainvoke(_media_turn(), Message(role="assistant"))

        assert response.content == "Done"
        assert len(client.requests) == 2
        assert _image_parts(client.requests[0]) == 2
        assert _image_parts(client.requests[1]) == 0
        assert "[2 image(s) removed from this message" in _all_text(client.requests[1])
        assert model.drop_images is True

    @pytest.mark.asyncio
    async def test_later_requests_of_the_task_send_no_images(self) -> None:
        client = _FakeClient(_image_rejection(), _completion("First"), _completion("Second"))
        model = _model_with(client)

        await model.ainvoke(_media_turn(), Message(role="assistant"))
        await model.ainvoke(_media_turn(), Message(role="assistant"))

        assert len(client.requests) == 3, "the second call must not pay another rejection"
        assert _image_parts(client.requests[2]) == 0

    @pytest.mark.asyncio
    async def test_persisted_messages_keep_their_images(self) -> None:
        client = _FakeClient(_image_rejection(), _completion("Done"))
        messages = _media_turn()

        await _model_with(client).ainvoke(messages, Message(role="assistant"))

        assert messages[-1].images is not None
        assert len(messages[-1].images) == 2, "stripping belongs to the request, not to the stored run"

    @pytest.mark.asyncio
    async def test_rejection_without_images_in_the_request_is_raised(self) -> None:
        client = _FakeClient(_image_rejection())

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.BadRequestError)):
            await _model_with(client).ainvoke([Message(role="user", content="hi")], Message(role="assistant"))
        assert len(client.requests) == 1

    @pytest.mark.asyncio
    async def test_other_bad_requests_are_raised(self) -> None:
        error = litellm.BadRequestError(message="prompt is too long", model="gpt-5", llm_provider="litellm_proxy")
        client = _FakeClient(error)
        model = _model_with(client)

        with pytest.raises(
            ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.BadRequestError), match="prompt is too long"
        ):
            await model.ainvoke(_media_turn(), Message(role="assistant"))
        assert len(client.requests) == 1
        assert model.drop_images is False

    @pytest.mark.asyncio
    async def test_a_second_rejection_is_raised(self) -> None:
        client = _FakeClient(_image_rejection(), _image_rejection())

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.BadRequestError)):
            await _model_with(client).ainvoke(_media_turn(), Message(role="assistant"))
        assert len(client.requests) == 2

    @pytest.mark.asyncio
    async def test_retry_without_images_is_refused_once_cancelled(self) -> None:
        import asyncio

        from agno.exceptions import RunCancelledException

        event = asyncio.Event()
        client = _FakeClient(_image_rejection())
        model = _model_with(client, cancel_event=event)
        original = client.acompletion

        async def cancel_on_rejection(**kwargs: object) -> object:
            try:
                return await original(**kwargs)
            finally:
                event.set()

        client.acompletion = cancel_on_rejection  # type: ignore[method-assign]

        with pytest.raises(RunCancelledException):
            await model.ainvoke(_media_turn(), Message(role="assistant"))
        assert len(client.requests) == 1

    @pytest.mark.asyncio
    async def test_stream_image_rejection_is_retried_without_images(self) -> None:
        client = _FakeClient(_image_rejection(), _chunks("Done"))

        chunks = [c async for c in _model_with(client).ainvoke_stream(_media_turn(), Message(role="assistant"))]

        assert "".join(c.content or "" for c in chunks) == "Done"
        assert len(client.requests) == 2
        assert _image_parts(client.requests[1]) == 0

    @pytest.mark.asyncio
    async def test_stream_failing_after_output_is_not_retried(self) -> None:
        class _MidStreamFailure:
            """Yields one chunk, then fails like a rejection would."""

            def __iter__(self) -> Iterator[object]:
                yield from _chunks("Partial")
                raise _image_rejection()

        client = _FakeClient(_MidStreamFailure())
        received: list[str] = []

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.BadRequestError)):  # ruff: ignore[pytest-raises-with-multiple-statements]
            async for chunk in _model_with(client).ainvoke_stream(_media_turn(), Message(role="assistant")):
                received.append(chunk.content or "")  # ruff: ignore[manual-list-comprehension] - keep chunks seen before the error
        assert received == ["Partial"]
        assert len(client.requests) == 1


class _ConcurrentClient:
    """Holds every call until two requests are in flight, then answers each by its own content.

    A request carrying image parts is rejected; any other request succeeds. This interleaves the
    two calls exactly where production does: both are formatted before either gets its answer.
    """

    def __init__(self) -> None:
        self.requests: list[list[dict]] = []
        self._both_sent = asyncio.Event()

    async def acompletion(self, **kwargs: object) -> object:
        request = kwargs["messages"]
        self.requests.append(request)  # type: ignore[arg-type]
        if len(self.requests) >= 2:
            self._both_sent.set()
        await self._both_sent.wait()
        if _image_parts(request):  # type: ignore[arg-type]
            raise _image_rejection()
        return _completion("Done")


class TestImageRejectionFallbackConcurrency:
    @pytest.mark.asyncio
    async def test_parallel_calls_on_one_model_each_keep_their_own_image_count(self) -> None:
        client = _ConcurrentClient()
        model = SafeLiteLLM(id="gpt-5", append_trailing_user_message=False)
        model.get_client = lambda: client  # type: ignore[method-assign]

        with_images, text_only = await asyncio.gather(
            model.ainvoke(_media_turn(), Message(role="assistant")),
            model.ainvoke([Message(role="user", content="hi")], Message(role="assistant")),
        )

        assert with_images.content == "Done", "the image request must fall back even with a call in parallel"
        assert text_only.content == "Done"
        assert len(client.requests) == 3
        assert model.drop_images is True


class _FakeCompactor:
    """Stands in for HistoryCompactor: replaces the request with a marked view, records each call."""

    def __init__(self, *, refit: bool = True) -> None:
        self.refit = refit
        self.views: list[list[Message]] = []
        self.forced: list[list[Message]] = []
        self.observed: list[int] = []
        self.calibrated: list[bool] = []

    async def view(self, messages: list[Message], tools: object = None, run_response: object = None) -> list[Message]:
        self.views.append(messages)
        return [Message(role="user", content="COMPACTED VIEW"), *messages[-1:]]

    async def force_fold(
        self, messages: list[Message], tools: object = None, run_response: object = None
    ) -> list[Message] | None:
        self.forced.append(messages)
        return [Message(role="user", content="REFOLDED VIEW"), *messages[-1:]] if self.refit else None

    async def observe(
        self, sent: list[Message], tools: object, provider_tokens: int, *, calibrate: bool = True
    ) -> None:
        self.observed.append(provider_tokens)
        self.calibrated.append(calibrate)


def _overflow() -> litellm.ContextWindowExceededError:
    return litellm.ContextWindowExceededError(
        message="prompt is too long: 1050000 tokens > 1000000 maximum",
        model="claude-sonnet-5",
        llm_provider="anthropic",
    )


def _proxied_overflow() -> litellm.BadRequestError:
    """The proxy can relay an overflow as a plain 400."""
    return litellm.BadRequestError(
        message="litellm.BadRequestError: AnthropicException - prompt is too long: 1050000 tokens",
        model="claude-sonnet-5",
        llm_provider="litellm_proxy",
    )


def _output_overflow() -> litellm.BadRequestError:
    """Anthropic counts the requested output against the window too."""
    return litellm.BadRequestError(
        message="AnthropicException - input length and `max_tokens` exceed context limit: 180000 + 64000 > 200000",
        model="claude-sonnet-5",
        llm_provider="litellm_proxy",
    )


class TestHistoryCompaction:
    @pytest.mark.asyncio
    async def test_the_compacted_view_is_what_is_sent(self) -> None:
        client = _FakeClient(_completion("Done"))
        compactor = _FakeCompactor()
        messages = [Message(role="user", content="old", from_history=True), Message(role="user", content="now")]

        await _model_with(client, compactor=compactor).ainvoke(messages, Message(role="assistant"))

        assert compactor.views == [messages]
        assert "COMPACTED VIEW" in _all_text(client.requests[0])
        assert "old" not in _all_text(client.requests[0])
        assert len(messages) == 2, "Agno's own list is never rewritten"

    @pytest.mark.asyncio
    async def test_the_stream_sends_the_compacted_view(self) -> None:
        client = _FakeClient(_chunks("Done"))
        compactor = _FakeCompactor()

        chunks = [
            chunk
            async for chunk in _model_with(client, compactor=compactor).ainvoke_stream(
                [Message(role="user", content="now")], Message(role="assistant")
            )
        ]

        assert [c.content for c in chunks] == ["Done"]
        assert "COMPACTED VIEW" in _all_text(client.requests[0])

    @pytest.mark.asyncio
    async def test_without_a_compactor_the_messages_are_sent_as_is(self) -> None:
        client = _FakeClient(_completion("Done"))

        await _model_with(client).ainvoke([Message(role="user", content="now")], Message(role="assistant"))

        assert _all_text(client.requests[0]) == "now"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", [_overflow, _proxied_overflow, _output_overflow])
    async def test_an_overflow_is_folded_and_resent_once(self, error: object) -> None:
        client = _FakeClient(error(), _completion("Done"))  # type: ignore[operator]
        compactor = _FakeCompactor()
        messages = [Message(role="user", content="now")]

        response = await _model_with(client, compactor=compactor).ainvoke(messages, Message(role="assistant"))

        assert response.content == "Done"
        assert compactor.forced == [messages]
        assert "REFOLDED VIEW" in _all_text(client.requests[1])

    @pytest.mark.asyncio
    async def test_a_streamed_overflow_is_folded_and_resent_once(self) -> None:
        client = _FakeClient(_overflow(), _chunks("Done"))
        compactor = _FakeCompactor()

        chunks = [
            chunk
            async for chunk in _model_with(client, compactor=compactor).ainvoke_stream(
                [Message(role="user", content="now")], Message(role="assistant")
            )
        ]

        assert [c.content for c in chunks] == ["Done"]
        assert "REFOLDED VIEW" in _all_text(client.requests[1])

    @pytest.mark.asyncio
    async def test_an_overflow_nothing_can_fold_is_raised(self) -> None:
        client = _FakeClient(_overflow())

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.ContextWindowExceededError)):
            await _model_with(client, compactor=_FakeCompactor(refit=False)).ainvoke(
                [Message(role="user", content="now")], Message(role="assistant")
            )
        assert len(client.requests) == 1

    @pytest.mark.asyncio
    async def test_an_overflow_without_a_compactor_is_raised(self) -> None:
        client = _FakeClient(_overflow())

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.ContextWindowExceededError)):
            await _model_with(client).ainvoke([Message(role="user", content="now")], Message(role="assistant"))

    @pytest.mark.asyncio
    async def test_other_bad_requests_are_not_folded(self) -> None:
        client = _FakeClient(litellm.BadRequestError(message="invalid tool schema", model="m", llm_provider="p"))
        compactor = _FakeCompactor()

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.BadRequestError)):
            await _model_with(client, compactor=compactor).ainvoke(
                [Message(role="user", content="now")], Message(role="assistant")
            )
        assert compactor.forced == []

    def test_trim_keeps_95_percent_of_the_window(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import digitalkin.community.agno.safe_litellm as safe_mod

        calls: list[dict] = []

        def fake_trim(messages: list[dict], model: str, **kwargs: object) -> list[dict]:
            calls.append(kwargs)
            return messages

        monkeypatch.setattr(safe_mod, "trim_messages", fake_trim)
        monkeypatch.setitem(safe_mod.litellm.model_cost, "claude-sonnet-4-6", {"max_input_tokens": 1000})

        _safe_model()._format_messages([Message(role="user", content="hi")])

        assert calls == [{"max_tokens": 950}]

    def test_trim_fits_the_input_budget_when_known(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The proxy model group is unknown to litellm: the budget from the spec drives the trim."""
        import digitalkin.community.agno.safe_litellm as safe_mod

        calls: list[dict] = []

        def fake_trim(messages: list[dict], model: str, **kwargs: object) -> list[dict]:
            calls.append(kwargs)
            return messages[1:]

        monkeypatch.setattr(safe_mod, "trim_messages", fake_trim)
        model = SafeLiteLLM(id="claude-sonnet-5", append_trailing_user_message=False, input_tokens=136_000)

        model._format_messages([Message(role="user", content="old"), Message(role="user", content="hi")])

        assert calls == [{"max_tokens": 129_200}]


def _usage(prompt_tokens: int) -> SimpleNamespace:
    return SimpleNamespace(
        prompt_tokens=prompt_tokens, completion_tokens=5, prompt_tokens_details=None, completion_tokens_details=None
    )


class TestTokenCalibration:
    @pytest.mark.asyncio
    async def test_the_provider_prompt_size_reaches_the_compactor(self) -> None:
        reply = _completion("Done")
        reply.usage = _usage(46_996)
        compactor = _FakeCompactor()

        await _model_with(_FakeClient(reply), compactor=compactor).ainvoke(
            [Message(role="user", content="now")], Message(role="assistant")
        )

        assert compactor.observed == [46_996]

    @pytest.mark.asyncio
    async def test_the_streamed_usage_reaches_the_compactor(self) -> None:
        chunks = _chunks("Done", None)
        chunks[-1].usage = _usage(12_345)
        compactor = _FakeCompactor()

        async for _ in _model_with(_FakeClient(chunks), compactor=compactor).ainvoke_stream(
            [Message(role="user", content="now")], Message(role="assistant")
        ):
            pass

        assert compactor.observed == [12_345]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("served", "calibrate"),
        [
            ({"name": "claude-sonnet-5", "requested_name": None}, True),
            ({"name": "gpt-5", "requested_name": "claude-sonnet-5"}, False),
        ],
    )
    async def test_a_fallback_count_is_kept_but_not_calibrated_on(self, served: dict, calibrate: bool) -> None:
        compactor = _FakeCompactor()
        model = _model_with(_FakeClient(_completion("Done")), compactor=compactor)

        await model._observe([], {}, MessageMetrics(input_tokens=700_000), {ModelInfo.PROVIDER_DATA_KEY: served})

        assert compactor.observed == [700_000], "every count reaches the mid-run fold"
        assert compactor.calibrated == [calibrate]

    @pytest.mark.asyncio
    async def test_no_usage_no_calibration(self) -> None:
        compactor = _FakeCompactor()

        await _model_with(_FakeClient(_completion("Done")), compactor=compactor).ainvoke(
            [Message(role="user", content="now")], Message(role="assistant")
        )

        assert compactor.observed == []


class TestStreamDropRetry:
    """A stream the proxy drops before its first chunk is resent once; one that produced output is not."""

    @staticmethod
    def _drop(*, pre_first_chunk: bool) -> MidStreamFallbackError:
        cause = litellm.APIConnectionError(message="Connection error.", llm_provider="openai", model="gpt-5")
        return MidStreamFallbackError(
            message=f"litellm.APIConnectionError: {cause}",
            model="gpt-5",
            llm_provider="openai",
            original_exception=cause,
            is_pre_first_chunk=pre_first_chunk,
        )

    @classmethod
    def _dropped_stream(cls, *chunks: str, pre_first_chunk: bool) -> object:
        drop = cls._drop(pre_first_chunk=pre_first_chunk)

        class _Dropped:
            def __iter__(self) -> Iterator[object]:
                yield from _chunks(*chunks)
                raise drop

        return _Dropped()

    @pytest.mark.regression
    async def test_drop_before_the_first_chunk_is_resent_once(self, caplog: pytest.LogCaptureFixture) -> None:
        client = _FakeClient(self._dropped_stream(pre_first_chunk=True), _chunks("Recovered"))

        with caplog.at_level(logging.WARNING):
            chunks = [
                c
                async for c in _model_with(client).ainvoke_stream(
                    [Message(role="user", content="hi")], Message(role="assistant")
                )
            ]

        assert "".join(c.content or "" for c in chunks) == "Recovered"
        assert len(client.requests) == 2
        assert client.requests[0] == client.requests[1]
        assert "[VALIDATE STREAM-DROP-RETRY]" in caplog.text

    @pytest.mark.edge_case
    async def test_a_second_drop_is_raised(self) -> None:
        client = _FakeClient(self._dropped_stream(pre_first_chunk=True), self._dropped_stream(pre_first_chunk=True))

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, MidStreamFallbackError)):
            async for _ in _model_with(client).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass
        assert len(client.requests) == 2

    @pytest.mark.edge_case
    async def test_drop_after_output_is_not_resent(self) -> None:
        client = _FakeClient(self._dropped_stream("Partial", pre_first_chunk=False))
        received: list[str] = []
        stream = _model_with(client).ainvoke_stream([Message(role="user", content="hi")], Message(role="assistant"))

        async def consume() -> None:
            async for chunk in stream:
                received.append(chunk.content or "")  # ruff: ignore[manual-list-comprehension]  # a comprehension drops what arrived before the raise

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, MidStreamFallbackError)):
            await consume()
        assert received == ["Partial"]
        assert len(client.requests) == 1

    @pytest.mark.edge_case
    async def test_drop_after_litellm_generated_content_is_not_resent(self) -> None:
        """LiteLLM may have generated content it never yielded: its own flag decides, not ours alone."""
        client = _FakeClient(self._dropped_stream(pre_first_chunk=False), _chunks("Unexpected"))

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, MidStreamFallbackError)):
            async for _ in _model_with(client).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass
        assert len(client.requests) == 1

    @pytest.mark.edge_case
    async def test_cancel_after_the_drop_refuses_the_resend(self) -> None:
        cancel = asyncio.Event()
        drop = self._drop(pre_first_chunk=True)

        class _DropThenCancel:
            def __iter__(self) -> Iterator[object]:
                cancel.set()
                raise drop
                yield  # pragma: no cover

        client = _FakeClient(_DropThenCancel(), _chunks("Unexpected"))

        with pytest.raises(RunCancelledException):
            async for _ in _model_with(client, cancel_event=cancel).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass
        assert len(client.requests) == 1


class TestNoBlindResend:
    """A request the proxy cut at its timeout is not resent unchanged; a fast transient failure is (DEV-937).

    litellm's ``num_retries`` resent a 504 twice, so one request too long for the proxy's 120 s
    cost 6 minutes before failing the same way.
    """

    @staticmethod
    def _timeout() -> litellm.Timeout:
        return litellm.Timeout(message="504 Gateway Time-out", model="gpt-5", llm_provider="litellm_proxy")

    @staticmethod
    def _unavailable() -> litellm.ServiceUnavailableError:
        return litellm.ServiceUnavailableError(message="503", model="gpt-5", llm_provider="litellm_proxy")

    @pytest.mark.regression
    async def test_a_request_cut_by_the_timeout_is_not_resent(self, caplog: pytest.LogCaptureFixture) -> None:
        client = _FakeClient(self._timeout(), _completion("Unexpected"))

        with (
            caplog.at_level(logging.WARNING),
            pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.Timeout)),
        ):
            await _model_with(client, delay_between_retries=0).ainvoke(
                [Message(role="user", content="hi")], Message(role="assistant")
            )
        assert len(client.requests) == 1
        assert "[VALIDATE NO-TIMEOUT-RESEND]" in caplog.text

    @pytest.mark.regression
    async def test_a_streamed_request_cut_by_the_timeout_is_not_resent(self) -> None:
        client = _FakeClient(self._timeout(), _chunks("Unexpected"))

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.Timeout)):
            async for _ in _model_with(client, delay_between_retries=0).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass
        assert len(client.requests) == 1

    async def test_a_transient_failure_is_resent_once(self) -> None:
        client = _FakeClient(self._unavailable(), _completion("Done"))

        response = await _model_with(client, delay_between_retries=0).ainvoke(
            [Message(role="user", content="hi")], Message(role="assistant")
        )

        assert response.content == "Done"
        assert len(client.requests) == 2
        assert client.requests[0] == client.requests[1]

    async def test_a_streamed_transient_failure_is_resent_once(self) -> None:
        client = _FakeClient(self._unavailable(), _chunks("Done"))

        chunks = [
            c
            async for c in _model_with(client, delay_between_retries=0).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            )
        ]

        assert "".join(c.content or "" for c in chunks) == "Done"
        assert len(client.requests) == 2

    @pytest.mark.edge_case
    async def test_a_second_transient_failure_is_raised(self) -> None:
        client = _FakeClient(self._unavailable(), self._unavailable())

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.ServiceUnavailableError)):
            await _model_with(client, delay_between_retries=0).ainvoke(
                [Message(role="user", content="hi")], Message(role="assistant")
            )
        assert len(client.requests) == 2

    @pytest.mark.edge_case
    async def test_a_rejected_request_is_not_resent(self) -> None:
        client = _FakeClient(litellm.BadRequestError(message="bad", model="gpt-5", llm_provider="p"))

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.BadRequestError)):
            await _model_with(client, delay_between_retries=0).ainvoke(
                [Message(role="user", content="hi")], Message(role="assistant")
            )
        assert len(client.requests) == 1


class _SseProxy:
    """Stands in for the LiteLLM proxy behind the real litellm and openai SSE decoding.

    Each call replays one scripted SSE body under a 200, so an error frame reaches ``SafeLiteLLM``
    exactly as litellm raises it.
    """

    def __init__(self, *bodies: bytes) -> None:
        self.bodies = list(bodies)
        self.requests: list[list[dict]] = []

    async def acompletion(self, **kwargs: object) -> object:
        self.requests.append(kwargs["messages"])  # type: ignore[arg-type]
        body = self.bodies.pop(0)
        transport = httpx.MockTransport(
            lambda _: httpx.Response(200, content=body, headers={"content-type": "text/event-stream"})
        )
        client = openai.AsyncOpenAI(
            api_key="test", base_url="http://proxy/v1", http_client=httpx.AsyncClient(transport=transport)
        )
        return await litellm.acompletion(**{
            **kwargs,
            "model": "litellm_proxy/gpt-5",
            "client": client,
            "api_key": "test",
            "api_base": "http://proxy/v1",
        })


class TestErrorFrameAfterPing:
    """Once the proxy has sent a keepalive ping, a failure arrives as an SSE error frame under a 200 (DEV-981).

    litellm surfaces it as a stream dropped before its first chunk; the frame's ``code`` says
    whether resending can help. A timeout resent unchanged costs its whole limit again.
    """

    @staticmethod
    def _error_frame(code: str, message: str = "Error processing stream start") -> bytes:
        error = {"message": message, "type": "invalid_request_error", "param": None, "code": code}
        return b": ping\n\n" * 3 + f"data: {json.dumps({'error': error})}\n\ndata: [DONE]\n\n".encode()

    @staticmethod
    def _reply(text: str, *, end: bool = True) -> bytes:
        """One text chunk; with ``end``, the ``finish_reason`` chunk litellm requires before ``[DONE]``."""
        chunk = {
            "id": "chatcmpl-1",
            "object": "chat.completion.chunk",
            "created": 0,
            "model": "gpt-5",
            "choices": [{"index": 0, "delta": {"role": "assistant", "content": text}, "finish_reason": None}],
        }
        stop = {**chunk, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}
        tail = f"data: {json.dumps(stop)}\n\ndata: [DONE]\n\n" if end else ""
        return f"data: {json.dumps(chunk)}\n\n{tail}".encode()

    @pytest.mark.regression
    @pytest.mark.parametrize("code", ["408", "504"])
    async def test_a_timeout_frame_is_not_resent(self, code: str, caplog: pytest.LogCaptureFixture) -> None:
        proxy = _SseProxy(self._error_frame(code), self._reply("Unexpected"))

        with (
            caplog.at_level(logging.WARNING),
            pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, MidStreamFallbackError)),
        ):
            async for _ in _model_with(proxy).ainvoke_stream(  # type: ignore[arg-type]
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass
        assert len(proxy.requests) == 1
        assert f"[VALIDATE STREAM-ERROR-FRAME] Error frame {code}" in caplog.text

    @pytest.mark.regression
    async def test_a_rejection_frame_is_not_resent(self) -> None:
        proxy = _SseProxy(self._error_frame("400", "Invalid request"), self._reply("Unexpected"))

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, MidStreamFallbackError)):
            async for _ in _model_with(proxy).ainvoke_stream(  # type: ignore[arg-type]
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass
        assert len(proxy.requests) == 1

    @pytest.mark.parametrize("code", ["429", "500", "503"])
    async def test_a_transient_frame_is_resent_once_after_the_retry_delay(
        self, code: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A 429/5xx frame was resent at once, hitting the rate limit or the failing upstream again."""
        sleep, delays = asyncio.sleep, []

        async def recorded_sleep(delay: float, *args: object) -> None:
            delays.append(delay)
            await sleep(0)

        monkeypatch.setattr(asyncio, "sleep", recorded_sleep)
        proxy = _SseProxy(self._error_frame(code), self._reply("Recovered"))

        with caplog.at_level(logging.INFO):
            chunks = [
                c
                async for c in _model_with(proxy, delay_between_retries=7).ainvoke_stream(  # type: ignore[arg-type]
                    [Message(role="user", content="hi")], Message(role="assistant")
                )
            ]

        assert "".join(c.content or "" for c in chunks) == "Recovered"
        assert len(proxy.requests) == 2
        assert proxy.requests[0] == proxy.requests[1]
        assert delays.count(7) == 1
        assert f"[VALIDATE STREAM-FRAME-BACKOFF] Error frame {code}" in caplog.text

    async def test_a_drop_without_a_code_is_resent_at_once(self, monkeypatch: pytest.MonkeyPatch) -> None:
        sleep, delays = asyncio.sleep, []

        async def recorded_sleep(delay: float, *args: object) -> None:
            delays.append(delay)
            await sleep(0)

        monkeypatch.setattr(asyncio, "sleep", recorded_sleep)
        client = _FakeClient(TestStreamDropRetry._dropped_stream(pre_first_chunk=True), _chunks("Recovered"))

        async for _ in _model_with(client, delay_between_retries=7).ainvoke_stream(
            [Message(role="user", content="hi")], Message(role="assistant")
        ):
            pass

        assert len(client.requests) == 2
        assert 7 not in delays

    @staticmethod
    def _rewrapped(code: str) -> MidStreamFallbackError:
        """A frame litellm wrapped twice, as its Responses bridge rebuilds the drop around the first wrapper."""
        frame = openai.APIError(
            "Error processing stream start", httpx.Request("POST", "http://proxy"), body={"code": code}
        )
        inner = MidStreamFallbackError(message="inner", model="gpt-5", llm_provider="p", is_pre_first_chunk=True)
        inner.__context__ = frame
        outer = MidStreamFallbackError(
            message="outer", model="gpt-5", llm_provider="p", original_exception=inner, is_pre_first_chunk=True
        )
        outer.__context__ = inner
        return outer

    @pytest.mark.regression
    @pytest.mark.parametrize("code", ["408", "504", "400"])
    async def test_a_frame_wrapped_twice_is_still_read(self, code: str) -> None:
        """The walk stopped on the inner wrapper (an APIError with no code) and resent a timeout (review B8)."""
        client = _FakeClient(self._rewrapped(code), [])

        with pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, MidStreamFallbackError)):
            async for _ in _model_with(client, delay_between_retries=0).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass
        assert len(client.requests) == 1

    @staticmethod
    async def _drain(model: SafeLiteLLM, received: list[str]) -> None:
        """Stream one request to its end, keeping the text of each chunk."""
        async for chunk in model.ainvoke_stream([Message(role="user", content="hi")], Message(role="assistant")):
            # ruff: ignore[manual-list-comprehension] - each chunk is kept as it arrives, before a mid-stream error
            received.append(chunk.content or "")

    @pytest.mark.edge_case
    async def test_an_error_frame_after_output_is_raised_not_resent(self) -> None:
        """A resend after the reply started would duplicate the text the user already received."""
        error = {"message": "upstream reset", "type": "server_error", "param": None, "code": "503"}
        body = self._reply("Début", end=False) + (f"data: {json.dumps({'error': error})}\n\ndata: [DONE]\n\n".encode())
        proxy = _SseProxy(body, self._reply("Unexpected"))
        received: list[str] = []

        with pytest.raises(Exception):  # ruff: ignore[pytest-raises-too-broad] - litellm's own error type for a mid-stream frame
            await self._drain(_model_with(proxy), received)  # type: ignore[arg-type]

        assert "".join(received) == "Début"
        assert len(proxy.requests) == 1

    @pytest.mark.edge_case
    async def test_an_unreadable_frame_is_resent_at_most_once(self) -> None:
        """A frame with no readable code is treated as a transient drop: one resend, never a loop."""
        broken = b": ping\n\n" * 2 + b"data: {not json at all\n\ndata: [DONE]\n\n"
        proxy = _SseProxy(broken, broken, self._reply("Unexpected"))

        with contextlib.suppress(Exception):  # only the number of requests matters here
            await self._drain(_model_with(proxy), [])  # type: ignore[arg-type]

        assert len(proxy.requests) <= 2

    @pytest.mark.edge_case
    async def test_a_frame_blaming_the_images_is_resent_without_them(self) -> None:
        proxy = _SseProxy(self._error_frame("400", "Could not process image"), self._reply("Done"))

        chunks = [
            c
            async for c in _model_with(proxy).ainvoke_stream(_media_turn(), Message(role="assistant"))  # type: ignore[arg-type]
        ]

        assert "".join(c.content or "" for c in chunks) == "Done"
        assert len(proxy.requests) == 2
        assert _image_parts(proxy.requests[1]) == 0


class TestStreamDiagnostics:
    """A streamed call that fails, or ends slowly, logs what it had received (timeout diagnosis)."""

    async def test_a_stream_cut_before_any_chunk_says_nothing_arrived(self, caplog: pytest.LogCaptureFixture) -> None:
        timeout = litellm.Timeout(message="504 Gateway Time-out", model="gpt-5", llm_provider="litellm_proxy")
        client = _FakeClient(timeout)

        with (
            caplog.at_level(logging.WARNING),
            pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, litellm.Timeout)),
        ):
            async for _ in _model_with(client, delay_between_retries=0).ainvoke_stream(
                [Message(role="user", content="hello")], Message(role="assistant")
            ):
                pass

        record = next(r for r in caplog.records if r.getMessage().startswith("Model stream failed"))
        assert "1 messages, 5 characters sent" in record.getMessage()
        assert "first chunk never" in record.getMessage()

    async def test_a_stream_dropped_after_output_says_what_it_received(self, caplog: pytest.LogCaptureFixture) -> None:
        client = _FakeClient(TestStreamDropRetry._dropped_stream("Partial", pre_first_chunk=False))

        with (
            caplog.at_level(logging.WARNING),
            pytest.raises(ModelCallError, check=lambda e: isinstance(e.__cause__, MidStreamFallbackError)),
        ):
            async for _ in _model_with(client).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass

        failed = [r.getMessage() for r in caplog.records if r.getMessage().startswith("Model stream failed")]
        assert len(failed) == 1
        assert "1 chunks, text 7 chars" in failed[0]

    async def test_a_fast_stream_logs_nothing(self, caplog: pytest.LogCaptureFixture) -> None:
        client = _FakeClient(_chunks("Done"))

        with caplog.at_level(logging.INFO):
            async for _ in _model_with(client).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass

        assert not [r for r in caplog.records if "Model stream" in r.getMessage()]

    async def test_a_slow_stream_logs_its_progress(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        readings = [0.0, 61.0]
        monkeypatch.setattr(
            "digitalkin.community.agno.stream_progress.time.monotonic",
            lambda: readings.pop(0) if len(readings) > 1 else readings[0],
        )
        client = _FakeClient(_chunks("Done"))

        with caplog.at_level(logging.INFO):
            async for _ in _model_with(client).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass

        slow = [r.getMessage() for r in caplog.records if r.getMessage().startswith("Slow model stream")]
        assert len(slow) == 1
        assert "first chunk at 61.0s" in slow[0]
