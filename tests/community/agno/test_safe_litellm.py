"""Tests for SafeLiteLLM — empty content must never reach litellm's Anthropic sanitizer."""

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Iterator
from typing import ClassVar

import httpx
import litellm
import openai
import pytest
from agno.compaction.prompts import SUMMARY_PREFIX
from agno.exceptions import RunCancelledException
from agno.media import Image
from agno.models.litellm import LiteLLM
from agno.models.message import Message
from agno.run.agent import RunOutput
from agno.utils.tokens import count_tokens
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from litellm.exceptions import MidStreamFallbackError
from litellm.litellm_core_utils.prompt_templates.factory import anthropic_messages_pt
from litellm.types.utils import Delta, ModelResponseStream, StreamingChoices

from digitalkin.community.agno.compaction import DkCompaction, HistoryCompactor
from digitalkin.community.agno.db import AGNO_STORAGE_CONFIG, StorageDb
from digitalkin.community.agno.safe_litellm import ModelCallError, SafeLiteLLM
from digitalkin.community.litellm import LiteLLMConfig, LiteLLMRegistry
from digitalkin.models.events import RunErrorCode
from tests.community.agno.agno_llm_storage_backend import StorageBackend

EMPTY_RESPONSE_NOTICE = SafeLiteLLM.empty_response_notice

PLACEHOLDER = "[System: Empty message content sanitised"

pytestmark = [pytest.mark.comp_community]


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


def _logged(caplog: pytest.LogCaptureFixture, prefix: str) -> list[str]:
    """Messages starting with ``prefix``, in order; a record caught by two handlers counts once."""
    records = {id(record): record for record in caplog.records}
    return [record.getMessage() for record in records.values() if record.getMessage().startswith(prefix)]


def _safe_model() -> SafeLiteLLM:
    return SafeLiteLLM(id="claude-sonnet-4-6", append_trailing_user_message=False)


def _stock_model() -> LiteLLM:
    return LiteLLM(id="claude-sonnet-4-6", append_trailing_user_message=False)


@pytest.mark.regression
class TestSafeLiteLLMFormatMessages:
    def test_empty_content_never_reaches_litellm_and_each_dropped_message_is_logged(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        messages = [
            *_conversation()[:2],
            Message(role="assistant", content="   "),
            *_conversation()[2:],
            Message(role="user", content=""),
        ]

        with caplog.at_level(logging.INFO, logger="digitalkin"):
            formatted = _safe_model()._format_messages(messages)

        assert formatted == [
            {"role": "user", "content": "What is the weather in Paris?"},
            {"role": "assistant", "tool_calls": [_tool_call()]},
            {"role": "tool", "content": "Sunny, 22C", "tool_call_id": "call_1", "name": "get_weather"},
            {"role": "assistant", "content": "It is sunny in Paris."},
        ]
        assert _logged(caplog, "Empty ") == [
            (
                "Empty assistant message dropped from the request (model=claude-sonnet-4-6): "
                "{'role': 'assistant', 'content': '   '}"
            ),
            "Empty user message dropped from the request (model=claude-sonnet-4-6): {'role': 'user', 'content': ''}",
        ]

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


_IMAGE_BLOCK = {"type": "image_url", "image_url": {"url": "https://example.com/x.png"}}


@pytest.mark.unit
class TestStripEmptyContentListBlocks:
    """A formatted message keeps its non-empty blocks; emptied, it loses its content or is dropped."""

    @pytest.mark.parametrize(
        ("msg", "expected"),
        [
            (
                {"role": "user", "content": [{"type": "text", "text": ""}, {"type": "text", "text": "keep me"}]},
                {"role": "user", "content": [{"type": "text", "text": "keep me"}]},
            ),
            (
                {"role": "user", "content": [{"type": "text", "text": " \n\t"}, _IMAGE_BLOCK]},
                {"role": "user", "content": [_IMAGE_BLOCK]},
            ),
            (
                {"role": "user", "content": [_IMAGE_BLOCK, {"type": "text", "text": None}, {"type": "text"}]},
                {"role": "user", "content": [_IMAGE_BLOCK]},
            ),
            (
                {"role": "assistant", "content": [{"type": "text", "text": "   "}], "tool_calls": [_tool_call()]},
                {"role": "assistant", "tool_calls": [_tool_call()]},
            ),
            (
                {"role": "assistant", "content": "", "tool_calls": [_tool_call()], "name": "kin"},
                {"role": "assistant", "tool_calls": [_tool_call()], "name": "kin"},
            ),
            ({"role": "assistant", "content": [{"type": "text", "text": ""}]}, None),
            ({"role": "assistant", "content": []}, None),
            ({"role": "user", "content": "  "}, None),
            ({"role": "assistant", "content": "", "tool_calls": []}, None),
        ],
        ids=[
            "empty-block-removed",
            "blank-block-before-an-image",
            "text-that-is-not-a-string",
            "emptied-list-with-tool-calls",
            "empty-string-with-tool-calls",
            "emptied-list-alone",
            "empty-list",
            "blank-string",
            "empty-tool-call-list",
        ],
    )
    def test_the_empty_parts_go_and_an_emptied_message_without_tool_calls_is_dropped(
        self, msg: dict, expected: dict | None
    ) -> None:
        assert _safe_model()._strip_empty_content(msg) == expected

    @pytest.mark.parametrize(
        "msg",
        [
            {"role": "tool", "content": "", "tool_call_id": "call_1"},
            {"role": "tool", "content": [{"type": "text", "text": ""}], "tool_call_id": "call_1"},
            {"role": "user", "content": [{"type": "text", "text": "a"}, _IMAGE_BLOCK]},
            {"role": "assistant", "content": "kept"},
        ],
        ids=["empty-tool-result", "empty-tool-block", "nothing-empty", "plain-text"],
    )
    def test_a_message_with_nothing_to_strip_is_returned_as_is(self, msg: dict) -> None:
        assert _safe_model()._strip_empty_content(msg) is msg


@pytest.mark.regression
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


@pytest.mark.unit
class TestTemperatureGate:
    @pytest.mark.parametrize(
        ("model_id", "accepted"),
        [
            ("claude-sonnet-5", False),
            ("claude-opus-5", False),
            ("claude-haiku-5.1", False),
            ("claude-sonnet-5-20260101", False),
            ("claude-haiku-4.5", True),
            ("claude-sonnet-4-5", True),  # the 5 is a minor version here
            ("claude-sonnet-50", True),  # another major version
            ("vertex_ai/claude-sonnet-5", True),  # a provider path is not a model group
            ("gpt-5", True),
        ],
    )
    def test_claude_5_family_is_detected(self, model_id: str, accepted: bool) -> None:
        assert SafeLiteLLM.supports_temperature(model_id) is accepted


CACHE = {"type": "ephemeral"}


def _cached_model() -> SafeLiteLLM:
    return SafeLiteLLM(id="claude-sonnet-5", append_trailing_user_message=False, enable_prompt_caching=True)


@pytest.mark.unit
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

    def test_a_multi_turn_request_marks_the_first_system_prompt_and_the_newest_turn_only(self) -> None:
        """Anthropic takes four breakpoints: the tools, the system prompt and the newest turn use three."""
        messages = [
            Message(role="system", content="You are a kin."),
            Message(role="user", content="q1"),
            Message(role="assistant", content="a1"),
            Message(role="system", content="Reminder."),
            Message(role="user", content="q2"),
            Message(role="assistant", content="a2"),
            Message(role="user", content="look", images=[Image(url="https://x.test/a.png")]),
        ]

        formatted = _cached_model()._format_messages(messages)

        assert formatted == [
            {"role": "system", "content": [{"type": "text", "text": "You are a kin.", "cache_control": CACHE}]},
            {"role": "user", "content": "q1"},
            {"role": "assistant", "content": "a1"},
            {"role": "system", "content": "Reminder."},
            {"role": "user", "content": "q2"},
            {"role": "assistant", "content": "a2"},
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "look", "cache_control": CACHE},
                    {"type": "image_url", "image_url": {"url": "https://x.test/a.png"}},
                ],
            },
        ]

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

    def test_only_the_last_text_block_of_the_newest_turn_is_marked(self) -> None:
        """The breakpoint caches the prefix up to the marked block: on an earlier block it leaves the rest out."""
        newest = {
            "role": "user",
            "content": [
                {"type": "text", "text": "first part"},
                {"type": "image_url", "image_url": {"url": "https://x.test/a.png"}},
                {"type": "text", "text": "second part"},
                {"type": "image_url", "image_url": {"url": "https://x.test/b.png"}},
            ],
        }

        (marked,) = _cached_model()._mark_cache_breakpoints([newest])

        assert marked["content"] == [
            {"type": "text", "text": "first part"},
            {"type": "image_url", "image_url": {"url": "https://x.test/a.png"}},
            {"type": "text", "text": "second part", "cache_control": CACHE},
            {"type": "image_url", "image_url": {"url": "https://x.test/b.png"}},
        ]
        assert "cache_control" not in newest["content"][2], "the formatted message is copied, not marked in place"

    def test_a_request_ending_on_an_assistant_turn_marks_no_assistant_content(self) -> None:
        """Only a user or tool message takes the newest-turn breakpoint; an assistant prefill is sent as written."""
        formatted = _cached_model()._format_messages([
            Message(role="system", content="You are a kin."),
            Message(role="user", content="q1"),
            Message(role="assistant", content="Sure, here"),
        ])

        assert formatted[-1] == {"role": "assistant", "content": "Sure, here"}
        assert [m for m in formatted if "cache_control" in str(m)] == [formatted[0]]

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


@pytest.mark.edge_case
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

        assert formatted[-1]["content"] == (
            "x" * 50 + "\n\n[Tool result truncated: the first 50 of 500 characters are shown. "
            "Ask the tool for a narrower result instead of repeating the same call.]"
        )
        assert formatted[-1]["tool_call_id"] == "call_1"

    def test_tool_result_under_the_cap_is_untouched(self) -> None:
        formatted = self._model()._format_messages(self._tool_turn(50))
        assert formatted[-1]["content"] == "x" * 50

        over_by_one = self._model()._format_messages(self._tool_turn(51))[-1]["content"]
        assert over_by_one.startswith("x" * 50 + "\n\n[Tool result truncated: the first 50 of 51 characters")

    def test_user_content_is_never_capped(self) -> None:
        formatted = self._model()._format_messages([Message(role="user", content="y" * 500)])
        assert formatted[-1]["content"] == "y" * 500

    def test_cap_applies_before_the_cache_breakpoint(self) -> None:
        formatted = self._model(enable_prompt_caching=True)._format_messages(self._tool_turn(500))
        assert formatted[-1] == {
            "role": "tool",
            "content": "x" * 50 + "\n\n[Tool result truncated: the first 50 of 500 characters are shown. "
            "Ask the tool for a narrower result instead of repeating the same call.]",
            "tool_call_id": "call_1",
            "name": "get_weather",
            "cache_control": CACHE,
        }

    def test_each_tool_result_is_capped_on_its_own_history_included(self) -> None:
        """A stored run holding an oversized result is replayed capped: the mission recovers."""
        calls = [_tool_call("call_1"), _tool_call("call_2")]
        messages = [
            Message(role="user", content="compare", from_history=True),
            Message(role="assistant", content=None, tool_calls=calls, from_history=True),
            Message(role="tool", content="a" * 49, tool_call_id="call_1", name="get_weather", from_history=True),
            Message(role="tool", content="b" * 80, tool_call_id="call_2", name="get_weather", from_history=True),
            Message(role="user", content="again"),
        ]

        formatted = self._model()._format_messages(messages)

        assert [m.get("content") for m in formatted if m["role"] == "tool"] == [
            "a" * 49,
            "b" * 50 + "\n\n[Tool result truncated: the first 50 of 80 characters are shown. "
            "Ask the tool for a narrower result instead of repeating the same call.]",
        ]


@pytest.mark.edge_case
class TestContextWindowTrim:
    """Over the window, the oldest turns leave whole: Gemini refuses a tool result without its call."""

    NOTE: ClassVar[dict] = {"role": "user", "content": "[Earlier messages were omitted to fit the context window.]"}

    @pytest.fixture
    def tiny_window(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._window(monkeypatch, 400)

    @staticmethod
    def _window(monkeypatch: pytest.MonkeyPatch, tokens: int) -> None:
        spec = {**litellm.model_cost.get("claude-sonnet-4-6", {}), "max_input_tokens": tokens, "max_tokens": tokens}
        monkeypatch.setitem(litellm.model_cost, "claude-sonnet-4-6", spec)

    @staticmethod
    def _count_chars(monkeypatch: pytest.MonkeyPatch) -> None:
        """One token per content character: the budget arithmetic is exact."""
        monkeypatch.setattr(
            litellm,
            "token_counter",
            lambda model, messages, **_: sum(len(str(m.get("content") or "")) for m in messages),
        )

    @staticmethod
    def _cached_tiny_model() -> SafeLiteLLM:
        return SafeLiteLLM(id="claude-sonnet-4-6", append_trailing_user_message=False, enable_prompt_caching=True)

    @staticmethod
    def _long_conversation() -> list[Message]:
        turns = [
            Message(role="user" if i % 2 == 0 else "assistant", content=f"turn {i} " + "word " * 100) for i in range(20)
        ]
        return [Message(role="system", content="You are a kin."), *turns]

    @staticmethod
    def _tool_loop(*, text_on_calls: bool, ends_with_user: bool, turns: int = 6) -> list[Message]:
        """A run of parallel tool calls as agno replays it: a call message often carries no text."""
        messages = [Message(role="system", content="You are a kin."), Message(role="user", content="go")]
        for turn in range(turns):
            messages += [
                Message(
                    role="assistant",
                    content="thinking " * 30 if text_on_calls else None,
                    tool_calls=[_tool_call(f"call_{turn}_a"), _tool_call(f"call_{turn}_b")],
                ),
                Message(role="tool", content="word " * 40, tool_call_id=f"call_{turn}_a", name="get_weather"),
                Message(role="tool", content="word " * 40, tool_call_id=f"call_{turn}_b", name="get_weather"),
            ]
        return [*messages, Message(role="user", content="done?")] if ends_with_user else messages

    @staticmethod
    def _last_turn_start(formatted: list[dict]) -> int:
        """Index of the newest turn: tool results and agno's media follow-up stay with their call."""
        return max(
            index
            for index, message in enumerate(formatted)
            if message["role"] not in {"system", "developer", "tool"}
            and not (message["role"] == "user" and formatted[index - 1]["role"] == "tool")
        )

    @staticmethod
    def _assert_every_call_answered_in_place(formatted: list[dict]) -> None:
        """Gemini's rule: N function calls are followed by exactly their N responses, and no other."""
        index = 0
        while index < len(formatted):
            message = formatted[index]
            assert message["role"] != "tool", f"tool result {message.get('tool_call_id')} sent without its call"
            calls = [call["id"] for call in message.get("tool_calls") or []]
            answers = formatted[index + 1 : index + 1 + len(calls)]
            assert [m.get("tool_call_id") for m in answers] == calls
            index += 1 + len(calls)

    @pytest.mark.parametrize("ends_with_user", [True, False], ids=["user-last", "tool-last"])
    @pytest.mark.parametrize("text_on_calls", [False, True], ids=["bare-calls", "calls-with-text"])
    def test_a_tool_loop_fits_every_window_with_each_call_beside_its_results(
        self, monkeypatch: pytest.MonkeyPatch, text_on_calls: bool, ends_with_user: bool
    ) -> None:
        """Swept so the cut lands on every message of a turn, with litellm's real token counter.

        litellm's ``trim_messages`` failed this: it cut between a call and its results (the Gemini 400
        "number of function response parts"), and on a call without text it sent the request untrimmed.
        """
        messages = self._tool_loop(text_on_calls=text_on_calls, ends_with_user=ends_with_user)
        full = SafeLiteLLM(id="not-in-the-map", append_trailing_user_message=False)._format_messages(messages)
        sizes = set()
        for window in range(150, 900, 7):
            self._window(monkeypatch, window)
            formatted = _safe_model()._format_messages(messages)

            self._assert_every_call_answered_in_place(formatted)
            assert formatted[0] == {"role": "system", "content": "You are a kin."}
            assert formatted[1]["role"] == "user", "the kept turns open with the user"
            kept = [m for m in formatted[1:] if m != self.NOTE]
            assert kept == full[len(full) - len(kept) :], "the newest messages are kept whole, in order, no gap"
            fits = litellm.token_counter(model="claude-sonnet-4-6", messages=formatted) <= int(window * 0.95)
            assert fits or len(kept) == len(full) - self._last_turn_start(full), (
                f"window {window}: over budget with older turns still sent"
            )
            sizes.add(len(formatted))
        assert len(sizes) > 3, "the sweep cut at many places"

    def test_a_request_under_the_window_is_sent_as_is(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        messages = self._tool_loop(text_on_calls=False, ends_with_user=True)
        full = SafeLiteLLM(id="not-in-the-map", append_trailing_user_message=False)._format_messages(messages)

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            formatted = _safe_model()._format_messages(messages)

        assert formatted == full
        assert _logged(caplog, "Message dropped") == []
        assert _logged(caplog, "[VALIDATE TRIM-WHOLE-TURNS]") == []

    def test_each_dropped_message_is_logged_by_identity_never_by_content(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        self._count_chars(monkeypatch)
        self._window(monkeypatch, 100)  # budget 95
        messages = [
            Message(role="system", content="kin"),
            Message(role="user", content="SECRET-ASK" + "q" * 20),
            Message(role="assistant", content=None, tool_calls=[_tool_call("call_1"), _tool_call("call_2")]),
            Message(role="tool", content="SECRET-RESULT" + "r" * 27, tool_call_id="call_1", name="get_weather"),
            Message(role="tool", content="s" * 30, tool_call_id="call_2", name="get_weather"),
            Message(role="assistant", content="a" * 20),
            Message(role="user", content="u" * 10),
        ]

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            formatted = _safe_model()._format_messages(messages)

        assert [(m["role"], m.get("content")) for m in formatted] == [
            ("system", "kin"),
            ("user", self.NOTE["content"]),
            ("assistant", "a" * 20),
            ("user", "u" * 10),
        ]
        assert _logged(caplog, "Message dropped") == [
            "Message dropped to fit the context window (model=claude-sonnet-4-6): user call_ids=[] chars=30",
            "Message dropped to fit the context window (model=claude-sonnet-4-6): assistant "
            "call_ids=['call_1', 'call_2'] chars=0",
            "Message dropped to fit the context window (model=claude-sonnet-4-6): tool call_ids=call_1 chars=40",
            "Message dropped to fit the context window (model=claude-sonnet-4-6): tool call_ids=call_2 chars=30",
        ]
        assert _logged(caplog, "[VALIDATE TRIM-WHOLE-TURNS]") == [
            "[VALIDATE TRIM-WHOLE-TURNS] Context window trim applied: 7 -> 4 messages, 2 oldest turns dropped, "
            f"about {3 + len(self.NOTE['content']) + 30} of 95 tokens (model=claude-sonnet-4-6)"
        ]
        assert "SECRET" not in caplog.text

    @pytest.mark.parametrize(("last", "dropped"), [(450, False), (451, True)], ids=["at-95%", "one-over"])
    def test_the_budget_is_95_percent_of_the_input_window(
        self, monkeypatch: pytest.MonkeyPatch, last: int, dropped: bool
    ) -> None:
        self._count_chars(monkeypatch)
        monkeypatch.setitem(litellm.model_cost, "claude-sonnet-4-6", {"max_input_tokens": 1000})
        messages = [Message(role="user", content="o" * 500), Message(role="user", content="n" * last)]

        formatted = _safe_model()._format_messages(messages)

        assert [m["content"][0] for m in formatted] == (["n"] if dropped else ["o", "n"])

    def test_the_input_budget_wins_over_the_model_map(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The proxy model group is unknown to litellm: the budget from the spec drives the trim."""
        self._count_chars(monkeypatch)
        monkeypatch.setitem(litellm.model_cost, "claude-sonnet-5", {"max_input_tokens": 1_000_000})
        model = SafeLiteLLM(id="claude-sonnet-5", append_trailing_user_message=False, input_tokens=1000)
        messages = [Message(role="user", content="o" * 500), Message(role="user", content="n" * 451)]

        assert [m["content"][0] for m in model._format_messages(messages)] == ["n"]

    def test_window_falls_back_to_max_tokens(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A map entry without `max_input_tokens` still bounds the prompt."""
        spec = {k: v for k, v in litellm.model_cost["claude-sonnet-4-6"].items() if k != "max_input_tokens"}
        monkeypatch.setitem(litellm.model_cost, "claude-sonnet-4-6", {**spec, "max_tokens": 400})
        assert len(_safe_model()._format_messages(self._long_conversation())) < 21

    def test_unknown_model_is_left_untouched(self) -> None:
        model = SafeLiteLLM(id="not-in-the-map", append_trailing_user_message=False)
        assert len(model._format_messages(self._long_conversation())) == 21

    def test_the_newest_turn_is_sent_even_when_it_alone_overflows(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Nothing older is left to drop: the request goes out and the overflow path takes over."""
        self._count_chars(monkeypatch)
        self._window(monkeypatch, 100)
        older = [Message(role="system", content="kin"), Message(role="user", content="old")]
        huge = Message(role="user", content="h" * 500)

        assert [m["content"] for m in _safe_model()._format_messages([*older, huge])] == ["kin", "h" * 500]
        assert [m["content"] for m in _safe_model()._format_messages([older[0], huge])] == ["kin", "h" * 500]

    def test_every_leading_system_message_is_kept(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._count_chars(monkeypatch)
        self._window(monkeypatch, 100)
        messages = [
            Message(role="system", content="kin"),
            Message(role="system", content="rules"),
            Message(role="user", content="o" * 80),
            Message(role="assistant", content="a" * 10),
        ]

        formatted = _safe_model()._format_messages(messages)

        assert [m["content"] for m in formatted] == ["kin", "rules", self.NOTE["content"], "a" * 10]

    def test_a_developer_system_prompt_is_never_dropped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """agno's ``system_message_role`` may be ``developer``: it is the system prompt all the same."""
        self._count_chars(monkeypatch)
        self._window(monkeypatch, 100)
        messages = [
            Message(role="developer", content="rules"),
            Message(role="user", content="o" * 90),
            Message(role="assistant", content="a" * 10),
        ]

        formatted = _safe_model()._format_messages(messages)

        assert [m["content"] for m in formatted] == ["rules", self.NOTE["content"], "a" * 10]

    def test_a_request_without_a_system_prompt_opens_with_the_note(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._count_chars(monkeypatch)
        self._window(monkeypatch, 100)
        messages = [Message(role="user", content="o" * 90), Message(role="assistant", content="a" * 10)]

        assert [m["content"] for m in _safe_model()._format_messages(messages)] == [self.NOTE["content"], "a" * 10]

    def test_a_tool_media_follow_up_leaves_with_the_call_that_made_it(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """agno sends a tool's image as a user message after the results: never kept without the call."""
        media = "The tool call above generated the attached media."
        messages = [
            Message(role="system", content="You are a kin."),
            Message(role="user", content="draw"),
            Message(role="assistant", content=None, tool_calls=[_tool_call("call_1")]),
            Message(role="tool", content="word " * 60, tool_call_id="call_1", name="get_weather"),
            Message(role="user", content=media, images=[Image(url="https://example.com/a.png")]),
            Message(role="assistant", content="word " * 60),
            Message(role="user", content="next"),
        ]
        for window in range(100, 600, 5):
            self._window(monkeypatch, window)
            formatted = _safe_model()._format_messages(messages)

            self._assert_every_call_answered_in_place(formatted)
            for index, message in enumerate(formatted):
                if media in str(message.get("content")):
                    assert formatted[index - 1]["role"] == "tool", f"window {window}: media sent without its call"

    def test_repeated_call_ids_still_leave_with_their_own_results(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """agno names an id-less call ``call_0`` in every turn: turns are cut by position, not by id."""
        messages = [Message(role="system", content="You are a kin."), Message(role="user", content="go")]
        for turn in range(5):
            messages += [
                Message(role="assistant", content=f"step {turn}", tool_calls=[_tool_call("call_0")]),
                Message(role="tool", content=f"result {turn} " + "word " * 40, tool_call_id="call_0", name="t"),
            ]
        for window in range(150, 700, 9):
            self._window(monkeypatch, window)
            formatted = _safe_model()._format_messages([*messages, Message(role="user", content="done")])

            self._assert_every_call_answered_in_place(formatted)
            steps = [m["content"].split()[1] for m in formatted if m["role"] == "assistant"]
            results = [m["content"].split()[1] for m in formatted if m["role"] == "tool"]
            assert steps == results, f"window {window}: a result kept with another turn's call"

    def test_the_request_is_counted_once_per_turn(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """litellm's trimmer recounted the kept messages for each one added: 77 s at 433k tokens."""
        counted: list[int] = []
        real = litellm.token_counter

        def counting(model: str, messages: list[dict], **kwargs: object) -> int:
            counted.append(len(messages))
            return real(model=model, messages=messages, **kwargs)

        monkeypatch.setattr(litellm, "token_counter", counting)
        self._window(monkeypatch, 400)
        messages = self._tool_loop(text_on_calls=False, ends_with_user=True, turns=12)

        formatted = _safe_model()._format_messages(messages)

        assert len(formatted) < len(messages)
        assert sum(counted) <= len(messages) + 1, "each message is counted once, plus the note"

    def test_a_history_opening_on_tool_results_is_sent_without_them(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A history cut after a call (agno's ``num_history_messages``) must not send its results alone."""
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        messages = [
            Message(role="system", content="kin"),
            Message(role="tool", content="SECRET-RESULT", tool_call_id="call_1", name="t", from_history=True),
            Message(role="tool", content="r" * 7, tool_call_id="call_2", name="t", from_history=True),
            Message(role="assistant", content="both done", from_history=True),
            Message(role="user", content="now"),
        ]

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            formatted = _safe_model()._format_messages(messages)

        assert [m["role"] for m in formatted] == ["system", "user", "assistant", "user"]
        assert formatted[1]["content"].startswith("[Earlier messages of this conversation were omitted")
        assert _logged(caplog, "[VALIDATE HISTORY-ORPHAN-RESULT]") == [
            "[VALIDATE HISTORY-ORPHAN-RESULT] History tool result dropped, its call is not in the request: "
            f"tool_call_id={call_id} chars={chars} (model=claude-sonnet-4-6)"
            for call_id, chars in (("call_1", 13), ("call_2", 7))
        ]
        assert "SECRET" not in caplog.text

    @settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(
        shape=st.lists(st.sampled_from(["user", "answer", "calls1", "calls3", "media"]), min_size=1, max_size=14),
        developer=st.booleans(),
        window=st.integers(min_value=60, max_value=1500),
        bare=st.booleans(),
    )
    def test_any_conversation_keeps_every_rule_at_any_window(
        self, monkeypatch: pytest.MonkeyPatch, shape: list[str], developer: bool, window: int, bare: bool
    ) -> None:
        """Random conversations and windows: pairs whole, system kept, newest suffix, user first, budget met."""
        messages = [Message(role="developer" if developer else "system", content="You are a kin.")]
        for index, kind in enumerate(shape):
            if kind == "user":
                messages.append(Message(role="user", content=f"ask {index} " + "word " * (index * 7 % 50)))
            elif kind == "answer":
                messages.append(Message(role="assistant", content=f"answer {index} " + "word " * (index * 11 % 60)))
            else:
                ids = [f"call_{index}_{n}" for n in range(3 if kind == "calls3" else 1)]
                messages.append(
                    Message(
                        role="assistant",
                        content=None if bare else f"calling {index}",
                        tool_calls=[_tool_call(call_id) for call_id in ids],
                    )
                )
                messages += [
                    Message(role="tool", content="word " * (index * 13 % 70), tool_call_id=call_id, name="t")
                    for call_id in ids
                ]
                if kind == "media":
                    messages.append(
                        Message(
                            role="user",
                            content="The tool call above generated the attached media.",
                            images=[Image(url="https://example.com/a.png")],
                        )
                    )
        full = SafeLiteLLM(id="not-in-the-map", append_trailing_user_message=False)._format_messages(messages)
        self._window(monkeypatch, window)

        formatted = _safe_model()._format_messages(messages)

        self._assert_every_call_answered_in_place(formatted)
        assert formatted[0] == full[0], "the system prompt is kept"
        kept = formatted[1:]
        if kept != full[1:]:
            assert kept[0] == self.NOTE or kept[0]["role"] == "user", "a trimmed request opens with the user"
            body = [m for m in kept if m != self.NOTE]
            assert body == full[len(full) - len(body) :], "the newest messages are kept whole, in order"
            fits = litellm.token_counter(model="claude-sonnet-4-6", messages=formatted) <= int(window * 0.95)
            assert fits or len(body) == len(full) - self._last_turn_start(full)

    @pytest.mark.usefixtures("tiny_window")
    def test_oldest_turns_are_dropped_to_fit_and_each_one_cut_is_logged(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            formatted = _safe_model()._format_messages(self._long_conversation())

        assert formatted[0] == {"role": "system", "content": "You are a kin."}
        assert formatted[1]["role"] == "user", "the kept turns open with the user"
        kept = [int(m["content"].split()[1]) for m in formatted[1:] if m != self.NOTE]
        assert 0 < len(kept) < 20
        assert kept == list(range(20 - len(kept), 20)), "the newest turns are kept, in order, with no gap"
        assert len(_logged(caplog, "Message dropped")) == 20 - len(kept)
        assert len(_logged(caplog, "[VALIDATE TRIM-WHOLE-TURNS]")) == 1

    def test_one_note_opens_a_trimmed_history_that_started_mid_exchange(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._window(monkeypatch, 400)
        history = [
            Message(role="assistant", content=f"answer {i} " + "word " * 60, from_history=True) for i in range(6)
        ]

        formatted = _safe_model()._format_messages([*history, Message(role="user", content="next")])

        notes = [m for m in formatted if m["role"] == "user" and m["content"].startswith("[Earlier messages")]
        assert formatted[0] in notes
        assert len(notes) == 1

    @pytest.mark.usefixtures("tiny_window")
    def test_trim_runs_before_cache_marking(self) -> None:
        formatted = self._cached_tiny_model()._format_messages(self._long_conversation())
        assert len(formatted) < 21
        assert formatted[0]["content"][-1]["cache_control"] == CACHE

    @pytest.mark.usefixtures("tiny_window")
    def test_stock_trimmer_gives_up_on_cache_marked_system_blocks(self, caplog: pytest.LogCaptureFixture) -> None:
        """Why litellm's trimmer is not used: on cache-marked blocks it logs an error and changes nothing."""
        from litellm.utils import trim_messages

        plain = _stock_model()._format_messages(self._long_conversation())
        marked = self._cached_tiny_model()._mark_cache_breakpoints(plain)
        with caplog.at_level(logging.ERROR, logger="LiteLLM"):
            untouched = trim_messages(marked, "claude-sonnet-4-6", max_tokens=300)
        assert "token trimming" in caplog.text
        assert len(untouched) == len(marked)

    def test_stock_trimmer_sends_a_tool_loop_untrimmed_when_it_must_shorten_a_bare_call(self) -> None:
        """Why litellm's trimmer is not used: shortening a call without text raises, and it gives up."""
        from litellm.utils import trim_messages

        messages = self._tool_loop(text_on_calls=False, ends_with_user=True)
        full = SafeLiteLLM(id="not-in-the-map", append_trailing_user_message=False)._format_messages(messages)

        size = litellm.token_counter(model="claude-sonnet-4-6", messages=full)

        gave_up = [
            budget
            for budget in range(100, size, 5)
            if len(trim_messages(full, "claude-sonnet-4-6", max_tokens=budget)) == len(full)
        ]

        assert gave_up, "litellm sends the request whole at some budgets it is over"


@pytest.mark.lifecycle
class TestCancelToken:
    @pytest.mark.asyncio
    async def test_ainvoke_refuses_after_cancel(self, monkeypatch: pytest.MonkeyPatch) -> None:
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
        event = asyncio.Event()
        event.set()
        model = SafeLiteLLM(id="claude-sonnet-5", cancel_event=event)
        monkeypatch.setattr(model, "get_client", lambda: pytest.fail("client must not be called"))
        with pytest.raises(RunCancelledException):
            async for _ in model.ainvoke_stream(
                messages=[Message(role="user", content="hi")], assistant_message=Message(role="assistant")
            ):
                pass

    @pytest.mark.parametrize("stream", [False, True], ids=["completion", "stream"])
    async def test_a_cancel_during_the_backoff_refuses_the_resend(
        self, monkeypatch: pytest.MonkeyPatch, stream: bool
    ) -> None:
        """The task is cancelled while a transient failure waits ``delay_between_retries``."""
        cancel, sleep = asyncio.Event(), asyncio.sleep

        async def cancelled_while_waiting(delay: float, *args: object) -> None:
            if delay == 7:
                cancel.set()
            await sleep(0)

        monkeypatch.setattr(asyncio, "sleep", cancelled_while_waiting)
        unavailable = litellm.ServiceUnavailableError(message="503", model="gpt-5", llm_provider="litellm_proxy")
        client = _FakeClient(unavailable, _chunks("Unexpected") if stream else _completion("Unexpected"))
        model = _model_with(client, cancel_event=cancel, delay_between_retries=7)

        with pytest.raises(RunCancelledException):
            await _reply(model, [Message(role="user", content="hi")], stream=stream)
        assert len(client.requests) == 1


@pytest.mark.edge_case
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


def _completion(content: str | None, tool_calls: list | None = None, prompt_tokens: int = 0) -> litellm.ModelResponse:
    """A completion as litellm hands it over; a proxy answer always carries a usage block."""
    message: dict = {"role": "assistant", "content": content}
    if tool_calls:
        message["tool_calls"] = tool_calls
    return litellm.ModelResponse(
        model="gpt-5",
        choices=[{"index": 0, "message": message, "finish_reason": "tool_calls" if tool_calls else "stop"}],
        usage=litellm.Usage(prompt_tokens=prompt_tokens, completion_tokens=5 if prompt_tokens else 0),
    )


def _chunks(*contents: str | None) -> list[ModelResponseStream]:
    return [ModelResponseStream(choices=[StreamingChoices(index=0, delta=Delta(content=c))]) for c in contents]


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


async def _reply(model: SafeLiteLLM, messages: list[Message], *, stream: bool) -> str | None:
    """Send one request as a completion or as a stream; return the text received."""
    if not stream:
        return (await model.ainvoke(messages, Message(role="assistant"))).content
    return "".join([chunk.content or "" async for chunk in model.ainvoke_stream(messages, Message(role="assistant"))])


def _model_with(client: _FakeClient, **kwargs: object) -> SafeLiteLLM:
    model = SafeLiteLLM(id="gpt-5", append_trailing_user_message=False, **kwargs)
    model.get_client = lambda: client  # type: ignore[method-assign]
    return model


def _last_text(request: list[dict]) -> str:
    content = request[-1]["content"]
    return content if isinstance(content, str) else content[-1]["text"]


@pytest.mark.regression
class TestEmptyReplyRecovery:
    @pytest.mark.asyncio
    async def test_non_empty_reply_is_not_retried(self) -> None:
        client = _FakeClient(_completion("Hello"))

        response = await _model_with(client).ainvoke([Message(role="user", content="hi")], Message(role="assistant"))

        assert response.content == "Hello"
        assert len(client.requests) == 1

    @pytest.mark.asyncio
    async def test_a_stream_ending_on_a_blank_chunk_is_not_empty(self) -> None:
        """The whole streamed text decides, not its last chunk: a reply often ends on a newline chunk."""
        client = _FakeClient(_chunks("Here is the answer.", "\n", ""), _chunks("Unexpected"))

        text = await _reply(_model_with(client), [Message(role="user", content="hi")], stream=True)

        assert text == "Here is the answer.\n"
        assert len(client.requests) == 1

    @pytest.mark.asyncio
    async def test_tool_call_reply_is_not_empty(self) -> None:
        client = _FakeClient(_completion(None, [_tool_call()]), _completion("Unexpected"))

        response = await _model_with(client).ainvoke([Message(role="user", content="hi")], Message(role="assistant"))

        assert response.tool_calls == [_tool_call()]
        assert response.content is None, "a reply that only calls a tool gets no notice"
        assert len(client.requests) == 1

    @pytest.mark.asyncio
    async def test_empty_reply_is_retried_with_a_continuation_prompt(self) -> None:
        client = _FakeClient(_completion("  "), _completion("Recovered"))
        messages = [Message(role="user", content="hi")]

        response = await _model_with(client).ainvoke(messages, Message(role="assistant"))

        assert response.content == "Recovered"
        assert (client.requests[1][-1]["role"], _last_text(client.requests[1])) == ("user", "Please continue.")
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
        assert len(client.requests) == 2, "the continuation retry still runs; only the notice is withheld"

    async def test_the_retry_reports_the_usage_of_both_requests(self) -> None:
        """Both requests were billed by the provider: the run's metrics count both prompts."""
        client = _FakeClient(_completion("  ", prompt_tokens=1_000), _completion("Recovered", prompt_tokens=1_010))

        response = await _model_with(client).ainvoke([Message(role="user", content="hi")], Message(role="assistant"))

        assert response.content == "Recovered"
        assert response.response_usage is not None
        assert (response.response_usage.input_tokens, response.response_usage.output_tokens) == (2_010, 10)

    async def test_a_stream_that_only_calls_a_tool_is_not_retried(self) -> None:
        call = {"index": 0, "id": "call_1", "type": "function", "function": {"name": "get_weather", "arguments": "{}"}}
        tool_only = [
            ModelResponseStream(choices=[StreamingChoices(index=0, delta=Delta(content=None, tool_calls=[call]))])
        ]
        client = _FakeClient(tool_only, _chunks("Unexpected"))

        chunks = [
            c
            async for c in _model_with(client).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            )
        ]

        assert [c.content for c in chunks] == [None]
        assert [tc["function"]["name"] for c in chunks for tc in c.tool_calls or []] == ["get_weather"]
        assert len(client.requests) == 1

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


@pytest.mark.edge_case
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
    async def test_a_url_the_provider_could_not_download_costs_only_the_url_images(self) -> None:
        """A URL the provider could not download is unfetchable, like one it could not fetch or found blocked."""
        rejection = litellm.BadRequestError(
            message="Failed to download image from http://localhost:3000/v1/files/f1: connection refused",
            model="gemini-4-argon",
            llm_provider="litellm_proxy",
        )
        client = _FakeClient(rejection, _completion("Done"))
        model = _model_with(client)

        await model.ainvoke(_mixed_turn(), Message(role="assistant"))

        assert (model.drop_image_urls, model.drop_images) == (True, False)
        assert _image_parts(client.requests[1]) == 1, "the inline image is still sent"

    @pytest.mark.asyncio
    async def test_a_fetch_wording_without_any_url_image_drops_the_inline_images(self) -> None:
        """Only URL images can be unfetchable: with none sent, the rejection costs the inline images."""
        rejection = litellm.BadRequestError(
            message="Could not fetch the image content: invalid image data", model="m", llm_provider="litellm_proxy"
        )
        client = _FakeClient(rejection, _completion("Done"))
        model = _model_with(client)
        inline_only = [Message(role="user", content="What is this?", images=[Image(content=b"\x89PNG", format="png")])]

        response = await model.ainvoke(inline_only, Message(role="assistant"))

        assert response.content == "Done"
        assert (model.drop_image_urls, model.drop_images) == (False, True)
        assert (_image_parts(client.requests[0]), _image_parts(client.requests[1])) == (1, 0)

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


@pytest.mark.regression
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


@pytest.mark.concurrency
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
        self.counted: list[list[object]] = []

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
        self.counted.append([message.content for message in sent])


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


@pytest.mark.unit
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

    @pytest.mark.parametrize("stream", [False, True], ids=["completion", "stream"])
    async def test_the_continuation_retry_sends_the_compacted_view_too(self, stream: bool) -> None:
        """The retry of an empty reply must not resend the full history the first request folded away."""
        client = _FakeClient(
            *((_chunks(""), _chunks("Recovered")) if stream else (_completion(""), _completion("Recovered")))
        )
        compactor = _FakeCompactor()
        model = _model_with(client, compactor=compactor)
        messages = [Message(role="user", content="old", from_history=True), Message(role="user", content="now")]

        assert await _reply(model, messages, stream=stream) == "Recovered"
        assert compactor.views == [messages, messages]
        assert [[m["content"] for m in request] for request in client.requests] == [
            ["COMPACTED VIEW", "now"],
            ["COMPACTED VIEW", "now", "Please continue."],
        ]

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

    async def test_an_overflow_after_streamed_output_is_raised_not_refolded(self) -> None:
        """A resend after the reply started would send the user the beginning twice."""

        class _OutputThenOverflow:
            def __iter__(self) -> Iterator[object]:
                yield from _chunks("Partial")
                raise _overflow()

        client = _FakeClient(_OutputThenOverflow(), _chunks("Duplicated"))
        compactor = _FakeCompactor()
        received: list[str] = []

        with pytest.raises(ModelCallError) as raised:  # ruff: ignore[pytest-raises-with-multiple-statements]
            async for chunk in _model_with(client, compactor=compactor).ainvoke_stream(
                [Message(role="user", content="now")], Message(role="assistant")
            ):
                received.append(chunk.content or "")  # ruff: ignore[manual-list-comprehension] - keep chunks seen before the error

        assert raised.value.code == RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED
        assert (received, len(client.requests), compactor.forced) == (["Partial"], 1, [])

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


class _SummaryModel:
    """The summarizer's LLM call, the only scripted part of the real compactor below."""

    id = "gpt-5"

    def __init__(self) -> None:
        self.requests = 0

    async def aresponse(self, messages: list[Message], **_: object) -> Message:
        self.requests += 1
        await asyncio.sleep(0)
        return Message(role="assistant", content="## Goal\nFOLDED")


@pytest.mark.parity
class TestRealCompactor:
    """``_FakeCompactor`` above answers what the tests tell it to: here the production compactor decides."""

    @pytest.fixture(autouse=True)
    async def release_storage_clients(self) -> AsyncIterator[None]:
        """Release the ``GrpcStorage`` clients a test built, so the circuit breaker does not outlive it."""
        yield
        await StorageBackend.close_all()

    @staticmethod
    def _turns(runs: int) -> list[Message]:
        history: list[Message] = []
        for index in range(runs):
            history.extend((
                Message(id=f"u{index}", role="user", content=f"question {index} " + "word " * 200, from_history=True),
                Message(
                    id=f"a{index}", role="assistant", content=f"answer {index} " + "word " * 200, from_history=True
                ),
            ))
        return [Message(role="system", content="You are a kin."), *history, Message(role="user", content="now")]

    @staticmethod
    def _compactor(summary: _SummaryModel, backend: StorageBackend, compact_at_tokens: int) -> HistoryCompactor:
        compaction = DkCompaction(
            model=summary,  # type: ignore[arg-type]
            compact_at_tokens=compact_at_tokens,
            uncompacted_runs=2,
            store_compacted_messages=False,
        )
        db = StorageDb(storage=backend.client(dict(AGNO_STORAGE_CONFIG)))
        return HistoryCompactor(compaction=compaction, db=db, session_id="s1", model_id="gpt-5")

    async def test_a_history_over_the_threshold_is_sent_folded_and_the_count_is_stored(self) -> None:
        summary, backend = _SummaryModel(), StorageBackend()
        client = _FakeClient(_completion("Done", prompt_tokens=1_234))
        messages = self._turns(5)

        await _model_with(client, compactor=self._compactor(summary, backend, 2_000)).ainvoke(
            messages, Message(role="assistant")
        )

        sent = client.requests[0]
        assert [m["role"] for m in sent] == ["system", "user", "user", "assistant", "user", "assistant", "user"]
        assert sent[1]["content"] == f"{SUMMARY_PREFIX}## Goal\nFOLDED"
        assert [m["content"].split(" word")[0] for m in sent[2:-1]] == [
            "question 3",
            "answer 3",
            "question 4",
            "answer 4",
        ]
        assert len(messages) == 12, "Agno's own list is never rewritten"
        record = backend.data("agno_compactions", "s1")
        assert record is not None
        assert (record["summary"], record["first_kept_message_id"]) == ("## Goal\nFOLDED", "u3")
        assert [sample[1] for sample in record["token_samples"]] == [1_234], "the provider's count calibrates"

    async def test_an_overflow_under_the_threshold_is_folded_and_resent(self) -> None:
        summary, backend = _SummaryModel(), StorageBackend()
        client = _FakeClient(_overflow(), _completion("Done"))

        response = await _model_with(client, compactor=self._compactor(summary, backend, 1_000_000)).ainvoke(
            self._turns(5), Message(role="assistant")
        )

        assert response.content == "Done"
        assert (len(client.requests[0]), len(client.requests[1])) == (12, 7)
        assert client.requests[1][1]["content"] == f"{SUMMARY_PREFIX}## Goal\nFOLDED"
        assert summary.requests == 1

    @staticmethod
    def _tools() -> list[dict]:
        """One tool whose definition weighs about 600 tokens, as a large tool schema does."""
        description = "Look up a record. " + "detail " * 600
        return [{"type": "function", "function": {"name": "lookup", "description": description, "parameters": {}}}]

    async def test_the_tool_definitions_count_toward_the_threshold_and_the_calibration(self) -> None:
        summary, backend = _SummaryModel(), StorageBackend()
        client = _FakeClient(_completion("Done", prompt_tokens=1_234))
        messages, tools = self._turns(5), self._tools()
        without, with_tools = count_tokens(messages[:-1], None, "gpt-5"), count_tokens(messages[:-1], tools, "gpt-5")
        compactor = self._compactor(summary, backend, (without + with_tools) // 2)

        await _model_with(client, compactor=compactor).ainvoke(messages, Message(role="assistant"), tools=tools)

        assert summary.requests == 1, "the history alone is under the threshold, the tools take it over"
        assert client.requests[0][1]["content"] == f"{SUMMARY_PREFIX}## Goal\nFOLDED"
        sent = await compactor.view(messages, tools)
        record = backend.data("agno_compactions", "s1")
        assert record is not None
        assert record["token_samples"] == [[count_tokens(sent, tools, "gpt-5"), 1_234]], "estimated with the tools"

    async def test_an_overflow_fold_is_credited_to_the_run_that_overflowed(self) -> None:
        summary, backend = _SummaryModel(), StorageBackend()
        client = _FakeClient(_overflow(), _completion("Done"))
        run = RunOutput(run_id="run-9", agent_id="a1", session_id="s1")

        await _model_with(client, compactor=self._compactor(summary, backend, 1_000_000)).ainvoke(
            self._turns(5), Message(role="assistant"), tools=self._tools(), run_response=run
        )

        record = backend.data("agno_compactions", "s1")
        assert record is not None
        assert (record["summary"], record["run_id"]) == ("## Goal\nFOLDED", "run-9")

    async def test_an_overflow_with_nothing_left_to_fold_is_raised_after_one_request(self) -> None:
        summary, backend = _SummaryModel(), StorageBackend()
        client = _FakeClient(_overflow(), _completion("Unexpected"))

        with pytest.raises(ModelCallError) as raised:
            await _model_with(client, compactor=self._compactor(summary, backend, 1_000_000)).ainvoke(
                self._turns(2), Message(role="assistant")
            )

        assert raised.value.code == RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED
        assert (len(client.requests), summary.requests, backend.writes) == (1, 0, 0)


@pytest.mark.unit
class TestTokenCalibration:
    @pytest.mark.asyncio
    async def test_the_provider_prompt_size_reaches_the_compactor(self) -> None:
        reply = _completion("Done", prompt_tokens=46_996)
        compactor = _FakeCompactor()

        await _model_with(_FakeClient(reply), compactor=compactor).ainvoke(
            [Message(role="user", content="now")], Message(role="assistant")
        )

        assert compactor.observed == [46_996]

    @pytest.mark.asyncio
    async def test_the_streamed_usage_reaches_the_compactor(self) -> None:
        chunks = _chunks("Done", None)
        chunks[-1].usage = litellm.Usage(prompt_tokens=12_345, completion_tokens=5)
        compactor = _FakeCompactor()

        async for _ in _model_with(_FakeClient(chunks), compactor=compactor).ainvoke_stream(
            [Message(role="user", content="now")], Message(role="assistant")
        ):
            pass

        assert compactor.observed == [12_345]

    @pytest.mark.parametrize(
        ("group", "calibrate"),
        [("gpt-5", True), ("claude-sonnet-5", False), (None, True)],
        ids=["requested-group", "fallback-group", "no-proxy-header"],
    )
    @pytest.mark.parametrize("stream", [False, True], ids=["completion", "stream"])
    async def test_a_fallback_count_is_kept_but_not_calibrated_on(
        self, monkeypatch: pytest.MonkeyPatch, group: str | None, calibrate: bool, stream: bool
    ) -> None:
        """The proxy names the group that answered in its headers; a fallback's tokenizer is another model's."""
        monkeypatch.setattr(
            LiteLLMRegistry,
            "_shared",
            LiteLLMRegistry(LiteLLMConfig(base_url="http://proxy.test", bearer_token="t")),  # ruff: ignore[hardcoded-password-func-arg] - a test token
        )
        headers = {"llm_provider-x-litellm-model-group": group} if group else {}
        if stream:
            reply: object = _chunks("Done", None)
            reply[0]._hidden_params = {"additional_headers": headers}  # type: ignore[index]
            reply[-1].usage = litellm.Usage(prompt_tokens=700_000, completion_tokens=5)  # type: ignore[index]
        else:
            reply = _completion("Done", prompt_tokens=700_000)
            reply._hidden_params = {"additional_headers": headers}  # type: ignore[attr-defined]
        compactor = _FakeCompactor()
        model = _model_with(_FakeClient(reply), compactor=compactor)

        assert await _reply(model, [Message(role="user", content="now")], stream=stream) == "Done"
        assert compactor.observed == [700_000], "every count reaches the mid-run fold"
        assert compactor.calibrated == [calibrate]

    @pytest.mark.parametrize("stream", [False, True], ids=["completion", "stream"])
    async def test_the_count_of_a_refolded_request_is_held_against_what_was_resent(self, stream: bool) -> None:
        """Calibrating the refolded request's count on the overflowing messages would skew every later fold."""
        if stream:
            resent: object = _chunks("Done", None)
            resent[-1].usage = litellm.Usage(prompt_tokens=777, completion_tokens=5)  # type: ignore[index]
        else:
            resent = _completion("Done", prompt_tokens=777)
        compactor = _FakeCompactor()
        model = _model_with(_FakeClient(_overflow(), resent), compactor=compactor)

        assert await _reply(model, [Message(role="user", content="now")], stream=stream) == "Done"
        assert (compactor.observed, compactor.counted) == ([777], [["REFOLDED VIEW", "now"]])

    @pytest.mark.asyncio
    async def test_no_usage_no_calibration(self) -> None:
        compactor = _FakeCompactor()

        await _model_with(_FakeClient(_completion("Done")), compactor=compactor).ainvoke(
            [Message(role="user", content="now")], Message(role="assistant")
        )

        assert compactor.observed == []


@pytest.mark.regression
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


@pytest.mark.regression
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

    @pytest.mark.parametrize(
        ("failure", "waits"),
        [
            (lambda: litellm.ServiceUnavailableError(message="503", model="gpt-5", llm_provider="p"), [7]),
            (lambda: litellm.RateLimitError(message="429", model="gpt-5", llm_provider="p"), [7]),
            (lambda: litellm.APIConnectionError(message="Connection error.", model="gpt-5", llm_provider="p"), [7]),
            (lambda: litellm.Timeout(message="504 Gateway Time-out", model="gpt-5", llm_provider="p"), []),
            (lambda: litellm.NotFoundError(message="404", model="gpt-5", llm_provider="p"), []),
        ],
        ids=["503", "429", "connection", "timeout", "404"],
    )
    @pytest.mark.parametrize("stream", [False, True], ids=["completion", "stream"])
    async def test_only_a_transient_failure_waits_the_retry_delay_and_only_once(
        self, monkeypatch: pytest.MonkeyPatch, failure: object, waits: list[int], stream: bool
    ) -> None:
        """Resent at once, a 429 hits the rate limit again; a timeout or a rejection is not resent at all."""
        sleep, delays = asyncio.sleep, []

        async def recorded_sleep(delay: float, *args: object) -> None:
            delays.append(delay)
            await sleep(0)

        monkeypatch.setattr(asyncio, "sleep", recorded_sleep)
        client = _FakeClient(failure(), _chunks("Done") if stream else _completion("Done"))  # type: ignore[operator]
        model = _model_with(client, delay_between_retries=7)

        try:
            assert await _reply(model, [Message(role="user", content="hi")], stream=stream) == "Done"
        except ModelCallError:
            assert waits == [], "a transient failure is resent, not raised"

        assert [delay for delay in delays if delay] == waits
        assert len(client.requests) == 1 + len(waits)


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


@pytest.mark.wire
class TestUsageChunk:
    """With ``include_usage`` the stream ends on a chunk that carries the usage and no choice."""

    async def test_a_stream_ending_on_a_usage_only_chunk_is_read_whole(self) -> None:
        base = {"id": "chatcmpl-1", "object": "chat.completion.chunk", "created": 0, "model": "gpt-5"}
        frames = [
            {
                **base,
                "choices": [{"index": 0, "delta": {"role": "assistant", "content": "Hello"}, "finish_reason": None}],
            },
            {**base, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]},
            {**base, "choices": [], "usage": {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}},
        ]
        body = "".join(f"data: {json.dumps(frame)}\n\n" for frame in frames) + "data: [DONE]\n\n"
        compactor = _FakeCompactor()

        chunks = [
            chunk
            async for chunk in _model_with(_SseProxy(body.encode()), compactor=compactor).ainvoke_stream(  # type: ignore[arg-type]
                [Message(role="user", content="hi")], Message(role="assistant")
            )
        ]

        assert "".join(c.content or "" for c in chunks) == "Hello"
        assert compactor.observed == [11], "the usage of the last chunk is read"


@pytest.mark.wire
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

        with pytest.raises(ModelCallError, match="upstream reset") as raised:
            await self._drain(_model_with(proxy), received)  # type: ignore[arg-type]

        assert raised.value.code == RunErrorCode.MODEL_STREAM_INTERRUPTED
        assert isinstance(raised.value.__cause__, MidStreamFallbackError)
        assert raised.value.__cause__.is_pre_first_chunk is False
        assert "".join(received) == "Début"
        assert len(proxy.requests) == 1

    @pytest.mark.edge_case
    async def test_an_unreadable_frame_is_resent_at_most_once(self) -> None:
        """A frame with no readable code is treated as a transient drop: one resend, never a loop."""
        broken = b": ping\n\n" * 2 + b"data: {not json at all\n\ndata: [DONE]\n\n"
        proxy = _SseProxy(broken, broken, self._reply("Unexpected"))

        with pytest.raises(ModelCallError) as raised:
            await self._drain(_model_with(proxy), [])  # type: ignore[arg-type]

        assert raised.value.code == RunErrorCode.MODEL_STREAM_INTERRUPTED
        assert len(proxy.requests) == 2

        recovered: list[str] = []
        proxy = _SseProxy(broken, self._reply("Recovered"))
        await self._drain(_model_with(proxy), recovered)  # type: ignore[arg-type]
        assert ("".join(recovered), len(proxy.requests)) == ("Recovered", 2)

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

    _OVERFLOW = "litellm.BadRequestError: AnthropicException - prompt is too long: 1050000 tokens > 1000000 maximum"

    async def test_an_overflow_frame_is_folded_and_resent_like_an_overflow_answer(self) -> None:
        """The class contract: a request rejected as too long is folded and resent once, streamed or not."""
        proxy = _SseProxy(self._error_frame("400", self._OVERFLOW), self._reply("Recovered"))
        compactor = _FakeCompactor()
        request = [Message(role="user", content="old turn", from_history=True), Message(role="user", content="hi")]

        chunks = [
            c
            async for c in _model_with(proxy, compactor=compactor).ainvoke_stream(  # type: ignore[arg-type]
                request, Message(role="assistant")
            )
        ]

        assert "".join(c.content or "" for c in chunks) == "Recovered"
        assert len(compactor.forced) == 1
        assert [m["content"] for m in proxy.requests[1]] == ["REFOLDED VIEW", "hi"]

    async def test_an_overflow_frame_is_reported_as_an_overflow(self) -> None:
        proxy = _SseProxy(self._error_frame("400", self._OVERFLOW), self._reply("Unexpected"))

        with pytest.raises(ModelCallError) as raised:
            await self._drain(_model_with(proxy), [])  # type: ignore[arg-type]

        assert (raised.value.code, len(proxy.requests)) == (RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED, 1)


@pytest.mark.unit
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
