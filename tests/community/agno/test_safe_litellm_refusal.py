"""SafeLiteLLM surfaces a provider refusal instead of completing silently.

Anthropic ends a refused request with ``stop_reason: "refusal"`` and no content; litellm maps it to
``finish_reason: "content_filter"``. Agno's LiteLLM model ignores ``finish_reason``, so the run used
to complete with empty content: no text ever reached the front, which just showed nothing.
SafeLiteLLM turns that finish reason into an ``OutputCheckError`` so the run ends on a
``RunErrorEvent`` (forwarded to the front as ``RUN_ERROR``) — and is not retried, because the same
request is refused again.
"""

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest
from agno.agent import Agent, RunEvent
from agno.exceptions import CheckTrigger, OutputCheckError
from agno.models.message import Message as AgnoMessage
from litellm.types.utils import Choices, Delta, Message, ModelResponse, ModelResponseStream, StreamingChoices, Usage

from digitalkin.community.agno.safe_litellm import ContentFilteredError, SafeLiteLLM

pytestmark = [pytest.mark.comp_community]


def _chunk(*, content: str | None = None, finish_reason: str | None = None) -> ModelResponseStream:
    return ModelResponseStream(
        choices=[StreamingChoices(index=0, delta=Delta(content=content), finish_reason=finish_reason)],
    )


def _completion(content: str | None, finish_reason: str) -> ModelResponse:
    return ModelResponse(
        choices=[Choices(index=0, message=Message(content=content), finish_reason=finish_reason)],
        usage=Usage(prompt_tokens=10, completion_tokens=3, total_tokens=13),
    )


class _FakeClient:
    """Stands in for the litellm module: replays a canned completion, or canned chunks, and counts calls."""

    def __init__(self, reply: list[ModelResponseStream] | ModelResponse) -> None:
        self.reply = reply
        self.calls = 0
        self.exhausted = False

    async def acompletion(self, **kwargs: Any) -> Any:
        self.calls += 1
        if not kwargs.get("stream"):
            return self.reply
        self.exhausted = False

        async def stream() -> AsyncIterator[ModelResponseStream]:  # ruff: ignore[unused-async] - an async generator
            for chunk in self.reply:  # type: ignore[union-attr]
                yield chunk
            self.exhausted = True

        return stream()


async def _run(chunks: list[ModelResponseStream]) -> tuple[list[Any], _FakeClient]:
    client = _FakeClient(chunks)
    agent = Agent(
        model=SafeLiteLLM(id="claude-opus-5", client=client),
        retries=3,
        delay_between_retries=0,
        telemetry=False,
    )
    events = [event async for event in agent.arun("Bonjour", stream=True, stream_events=True)]
    return events, client


@pytest.mark.regression
class TestStreamingRefusal:
    async def test_refusal_ends_the_run_on_one_error_event_and_is_not_retried(self) -> None:
        events, client = await _run([_chunk(content=""), _chunk(finish_reason="content_filter")])

        errors = [event for event in events if event.event == RunEvent.run_error]
        assert len(errors) == 1
        assert errors[0].error_type == "MODEL_CONTENT_FILTERED"
        assert errors[0].content == "The provider's content filter stopped the response (model=claude-opus-5)."
        assert not [event for event in events if event.event == RunEvent.run_completed]
        assert client.calls == 1, "agent retries=3: the same request would be refused again"

    async def test_refusal_after_partial_text_still_errors(self) -> None:
        events, client = await _run([_chunk(content="Je vais"), _chunk(finish_reason="content_filter")])

        assert [e.content for e in events if e.event == RunEvent.run_content] == ["Je vais"]
        errors = [event for event in events if event.event == RunEvent.run_error]
        assert [e.error_type for e in errors] == ["MODEL_CONTENT_FILTERED"]
        assert not [event for event in events if event.event == RunEvent.run_completed]
        assert client.calls == 1

    async def test_the_stream_is_read_to_its_end_before_the_refusal_is_raised(self) -> None:
        """Raising mid-stream left litellm's response open: "Unclosed client session" after a refusal (DEV-978)."""
        events, client = await _run([
            _chunk(content=""),
            _chunk(finish_reason="content_filter"),
            _chunk(content=None),
        ])

        assert client.exhausted, "the stream is consumed, so litellm closes its response"
        errors = [event for event in events if event.event == RunEvent.run_error]
        assert [e.error_type for e in errors] == ["MODEL_CONTENT_FILTERED"]
        assert client.calls == 1

    async def test_a_refusal_does_not_leak_into_the_next_call_of_the_task(self) -> None:
        """The refusal waits in a context variable until the stream ends: it is raised once, then gone."""
        refused = [_chunk(content=""), _chunk(finish_reason="content_filter")]
        model = SafeLiteLLM(id="claude-opus-5", client=_FakeClient(refused))
        with pytest.raises(ContentFilteredError):
            async for _ in model.ainvoke_stream(
                [AgnoMessage(role="user", content="hi")], AgnoMessage(role="assistant")
            ):
                pass

        model.client = _FakeClient([_chunk(content="Bonjour !"), _chunk(finish_reason="stop")])
        received = [
            c.content
            async for c in model.ainvoke_stream([AgnoMessage(role="user", content="hi")], AgnoMessage(role="assistant"))
        ]

        assert "".join(c or "" for c in received) == "Bonjour !"

    async def test_a_refusal_on_a_stream_that_then_broke_does_not_fail_the_next_call(self) -> None:
        """The stream fails before its end, so the noted refusal is never raised: the next stream starts clean."""

        class _BrokenAfterRefusal(_FakeClient):
            async def acompletion(self, **kwargs: Any) -> Any:
                async def stream() -> AsyncIterator[ModelResponseStream]:
                    yield _chunk(finish_reason="content_filter")
                    await asyncio.sleep(0)
                    msg = "peer closed the stream"
                    raise ConnectionResetError(msg)

                return stream()

        model = SafeLiteLLM(id="claude-opus-5", client=_BrokenAfterRefusal([]))
        with pytest.raises(ConnectionResetError):
            async for _ in model.ainvoke_stream(
                [AgnoMessage(role="user", content="hi")], AgnoMessage(role="assistant")
            ):
                pass

        model.client = _FakeClient([_chunk(content="Bonjour !"), _chunk(finish_reason="stop")])
        received = [
            c.content
            async for c in model.ainvoke_stream([AgnoMessage(role="user", content="hi")], AgnoMessage(role="assistant"))
        ]

        assert "".join(c or "" for c in received) == "Bonjour !"

    @pytest.mark.parametrize("finish_reason", ["stop", "length", "tool_calls"])
    async def test_another_finish_reason_completes(self, finish_reason: str) -> None:
        events, client = await _run([_chunk(content="Bonjour !"), _chunk(finish_reason=finish_reason)])

        assert not [event for event in events if event.event == RunEvent.run_error]
        completed = [event for event in events if event.event == RunEvent.run_completed]
        assert [e.content for e in completed] == ["Bonjour !"]
        assert client.calls == 1


@pytest.mark.unit
class TestNonStreamingRefusal:
    def test_refused_response_raises(self) -> None:
        with pytest.raises(ContentFilteredError) as raised:
            SafeLiteLLM(id="claude-opus-5")._parse_provider_response(_completion("", "content_filter"))

        assert isinstance(raised.value, OutputCheckError), "agno never retries an output check"
        assert raised.value.type == "MODEL_CONTENT_FILTERED"
        assert raised.value.check_trigger == CheckTrigger.OUTPUT_NOT_ALLOWED
        assert str(raised.value) == "The provider's content filter stopped the response (model=claude-opus-5)."

    @pytest.mark.parametrize("finish_reason", ["stop", "length"])
    def test_normal_response_parses(self, finish_reason: str) -> None:
        parsed = SafeLiteLLM(id="claude-opus-5")._parse_provider_response(_completion("Bonjour !", finish_reason))

        assert parsed.content == "Bonjour !"

    async def test_a_refused_completion_is_asked_once(self) -> None:
        client = _FakeClient(_completion(None, "content_filter"))
        model = SafeLiteLLM(id="claude-opus-5", client=client)

        with pytest.raises(ContentFilteredError):
            await model.ainvoke([AgnoMessage(role="user", content="hi")], AgnoMessage(role="assistant"))

        assert client.calls == 1, "an empty refused reply is not mistaken for an empty reply to recover"
