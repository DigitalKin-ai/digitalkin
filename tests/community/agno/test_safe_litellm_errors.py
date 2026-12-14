"""SafeLiteLLM turns provider failures into RunErrorCode values that reach agno's RUN_ERROR."""

import asyncio
import logging
from typing import Any

import httpx
import openai
import pytest
from agno.agent import Agent, RunEvent
from agno.exceptions import OutputCheckError, RunCancelledException
from agno.models.message import Message
from litellm import exceptions as llm
from litellm.types.utils import Delta, ModelResponseStream, StreamingChoices

from digitalkin.community.agno.safe_litellm import ModelCallError, SafeLiteLLM
from digitalkin.models.events import RunErrorCode


def _response(status: int) -> httpx.Response:
    return httpx.Response(status, request=httpx.Request("POST", "http://proxy"))


pytestmark = [pytest.mark.comp_community]


def _kw() -> dict[str, Any]:
    return {"model": "m", "llm_provider": "litellm_proxy"}


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (llm.ContentPolicyViolationError(message="policy", **_kw()), RunErrorCode.MODEL_CONTENT_FILTERED),
        (llm.ContextWindowExceededError(message="too long", **_kw()), RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED),
        (llm.PaymentRequiredError(message="pay", **_kw()), RunErrorCode.MODEL_BUDGET_EXCEEDED),
        (llm.BudgetExceededError(current_cost=2.0, max_budget=1.0), RunErrorCode.MODEL_BUDGET_EXCEEDED),
        (llm.BadRequestError(message="bad", **_kw()), RunErrorCode.MODEL_REQUEST_INVALID),
        (
            llm.BadRequestError(message="prompt is too long: 250000 tokens > 200000 maximum", **_kw()),
            RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED,
        ),
        (
            llm.BadRequestError(
                message="The input token count (1200000) exceeds the maximum number of tokens allowed (1048576).",
                **_kw(),
            ),
            RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED,
        ),
        (
            llm.BadRequestError(message="Request token count exceeds the limit of 1048576", **_kw()),
            RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED,
        ),
        (
            llm.BadRequestError(message="max_tokens: 1048576 > 65536, which is the maximum allowed", **_kw()),
            RunErrorCode.MODEL_REQUEST_INVALID,
        ),
        (
            llm.UnprocessableEntityError(message="422", response=_response(422), **_kw()),
            RunErrorCode.MODEL_REQUEST_INVALID,
        ),
        (llm.AuthenticationError(message="401", **_kw()), RunErrorCode.MODEL_AUTHENTICATION_FAILED),
        (
            llm.PermissionDeniedError(message="403", response=_response(403), **_kw()),
            RunErrorCode.MODEL_PERMISSION_DENIED,
        ),
        (llm.NotFoundError(message="404", **_kw()), RunErrorCode.MODEL_NOT_FOUND),
        (llm.RateLimitError(message="429", **_kw()), RunErrorCode.MODEL_RATE_LIMITED),
        (
            llm.InternalServerError(message="AnthropicError - overloaded_error: Overloaded", **_kw()),
            RunErrorCode.MODEL_OVERLOADED,
        ),
        (llm.APIError(status_code=529, message="Overloaded", **_kw()), RunErrorCode.MODEL_OVERLOADED),
        (llm.Timeout(message="timed out", **_kw()), RunErrorCode.MODEL_TIMEOUT),
        (openai.APITimeoutError(request=httpx.Request("POST", "http://proxy")), RunErrorCode.MODEL_TIMEOUT),
        (llm.MidStreamFallbackError(message="dropped", **_kw()), RunErrorCode.MODEL_STREAM_INTERRUPTED),
        (llm.ServiceUnavailableError(message="503", **_kw()), RunErrorCode.MODEL_UNAVAILABLE),
        (llm.BadGatewayError(message="502", **_kw()), RunErrorCode.MODEL_UNAVAILABLE),
        (llm.InternalServerError(message="500", **_kw()), RunErrorCode.MODEL_UNAVAILABLE),
        (llm.APIConnectionError(message="refused", **_kw()), RunErrorCode.MODEL_UNAVAILABLE),
        (llm.APIError(status_code=500, message="boom", **_kw()), RunErrorCode.MODEL_UNAVAILABLE),
        # "overloaded" only decides among the failures no narrower case claimed
        (llm.ServiceUnavailableError(message="upstream OVERLOADED, retry", **_kw()), RunErrorCode.MODEL_OVERLOADED),
        (llm.APIConnectionError(message="Overloaded", **_kw()), RunErrorCode.MODEL_OVERLOADED),
        (llm.RateLimitError(message="429 - Overloaded", **_kw()), RunErrorCode.MODEL_RATE_LIMITED),
        (llm.Timeout(message="timed out: upstream overloaded", **_kw()), RunErrorCode.MODEL_TIMEOUT),
        (llm.BadRequestError(message="the tool list is overloaded", **_kw()), RunErrorCode.MODEL_REQUEST_INVALID),
        (llm.MidStreamFallbackError(message="overloaded mid-stream", **_kw()), RunErrorCode.MODEL_STREAM_INTERRUPTED),
        (llm.AuthenticationError(message="prompt is too long", **_kw()), RunErrorCode.MODEL_AUTHENTICATION_FAILED),
        (ValueError("x"), None),
        (ValueError("overloaded"), None),
        (TimeoutError("timed out"), None),
        (asyncio.TimeoutError(), None),
    ],
)
@pytest.mark.contract
def test_error_code_table(exc: Exception, expected: RunErrorCode | None) -> None:
    assert SafeLiteLLM.error_code(exc) is expected


@pytest.mark.parametrize(
    ("exc", "broader", "expected"),
    [
        (
            llm.MidStreamFallbackError(message="d", **_kw()),
            llm.ServiceUnavailableError(message="x", **_kw()),
            "MODEL_STREAM_INTERRUPTED",
        ),
        (
            llm.ContentPolicyViolationError(message="p", **_kw()),
            llm.BadRequestError(message="x", **_kw()),
            "MODEL_CONTENT_FILTERED",
        ),
        (
            llm.ContextWindowExceededError(message="c", **_kw()),
            llm.BadRequestError(message="x", **_kw()),
            "MODEL_CONTEXT_LENGTH_EXCEEDED",
        ),
        (
            llm.PaymentRequiredError(message="p", **_kw()),
            llm.BadRequestError(message="x", **_kw()),
            "MODEL_BUDGET_EXCEEDED",
        ),
        (
            llm.Timeout(message="t", **_kw()),
            openai.APIConnectionError(request=httpx.Request("POST", "http://proxy")),
            "MODEL_TIMEOUT",
        ),
    ],
)
@pytest.mark.unit
def test_subclass_precedence(exc: Exception, broader: Exception, expected: str) -> None:
    """Each of these is also an instance of a broader class that has another code of its own."""
    assert isinstance(exc, type(broader))
    assert SafeLiteLLM.error_code(broader) not in {None, RunErrorCode[expected]}
    assert SafeLiteLLM.error_code(exc) is RunErrorCode[expected]


class _RaisingClient:
    """Stands in for the litellm module: every completion raises ``error``."""

    def __init__(self, error: BaseException) -> None:
        self.error = error
        self.calls = 0

    async def acompletion(self, **_: Any) -> Any:
        self.calls += 1
        raise self.error


async def _stream_run_error(error: BaseException) -> Any:
    agent = Agent(
        model=SafeLiteLLM(id="claude-sonnet-5", client=_RaisingClient(error)),
        retries=0,
        telemetry=False,
    )
    events = [e async for e in agent.arun("Bonjour", stream=True, stream_events=True)]
    errors = [e for e in events if e.event == RunEvent.run_error]
    assert len(errors) == 1
    return errors[0]


class _StreamingClient:
    """Stands in for the litellm module: streams one text chunk per item of ``texts``."""

    def __init__(self, *texts: str) -> None:
        self.texts = texts

    async def acompletion(self, **_: Any) -> Any:
        async def stream() -> Any:  # ruff: ignore[unused-async] - an async generator
            for text in self.texts:
                yield ModelResponseStream(choices=[StreamingChoices(index=0, delta=Delta(content=text))])

        return stream()


def _model(error: BaseException) -> SafeLiteLLM:
    return SafeLiteLLM(id="claude-sonnet-5", client=_RaisingClient(error))


@pytest.mark.regression
class TestReachesAgno:
    @pytest.mark.parametrize(
        ("cause", "code"),
        [
            (llm.RateLimitError(message="quota hit", **_kw()), "MODEL_RATE_LIMITED"),
            (llm.ContextWindowExceededError(message="quota hit", **_kw()), "MODEL_CONTEXT_LENGTH_EXCEEDED"),
            (llm.AuthenticationError(message="quota hit", **_kw()), "MODEL_AUTHENTICATION_FAILED"),
            (llm.Timeout(message="quota hit", **_kw()), "MODEL_TIMEOUT"),
        ],
    )
    async def test_stream_failure_reaches_agno_as_code(self, cause: Exception, code: str) -> None:
        error = await _stream_run_error(cause)

        assert error.error_type == code
        assert "quota hit" in error.content
        assert error.content.startswith("claude-sonnet-5: ")

    async def test_non_stream_failure_raises_classified_error(self) -> None:
        cause = llm.AuthenticationError(message="key revoked", **_kw())
        model = _model(cause)

        with pytest.raises(ModelCallError, match=r"^claude-sonnet-5: .*key revoked") as raised:
            await model.ainvoke([Message(role="user", content="hi")], Message(role="assistant"))

        assert raised.value.code is RunErrorCode.MODEL_AUTHENTICATION_FAILED
        assert raised.value.type == "MODEL_AUTHENTICATION_FAILED"
        assert raised.value.__cause__ is cause
        assert model.client.calls == 1, "a rejected key is not tried again"

    @pytest.mark.parametrize(
        "error",
        [RunCancelledException("stop"), ValueError("bad"), OutputCheckError("guard"), asyncio.CancelledError()],
    )
    async def test_non_model_exceptions_pass_through(self, error: BaseException) -> None:
        with pytest.raises(type(error)) as raised:
            async for _ in _model(error).ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass

        assert raised.value is error

    async def test_classification_is_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level(logging.WARNING):
            await _stream_run_error(llm.RateLimitError(message="quota hit", **_kw()))

        assert "[VALIDATE RUN-ERROR-CODE-MODEL] RateLimitError -> MODEL_RATE_LIMITED" in caplog.text

    @pytest.mark.edge_case
    async def test_early_close_is_not_classified(self, caplog: pytest.LogCaptureFixture) -> None:
        """A consumer that stops reading closes the stream with GeneratorExit, not a provider failure."""
        stream = SafeLiteLLM(id="claude-sonnet-5", client=_StreamingClient("Hel", "lo")).ainvoke_stream(
            [Message(role="user", content="hi")], Message(role="assistant")
        )

        with caplog.at_level(logging.WARNING):
            first = await anext(stream)
            await stream.aclose()

        assert first.content == "Hel"
        assert "[VALIDATE RUN-ERROR-CODE-MODEL]" not in caplog.text
        with pytest.raises(StopAsyncIteration):
            await anext(stream)
