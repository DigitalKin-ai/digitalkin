"""What the LiteLLM proxy answers over HTTP, read by ``SafeLiteLLM`` through the real litellm and openai clients.

Every other ``SafeLiteLLM`` test raises a litellm exception class by hand. Here the proxy answers a
status and a body, litellm picks the exception, and the test holds the result to the documented
table (``docs/gateway_protocol.md``, RUN_ERROR codes) and to the resend rule of the 1.0.7 changelog:
"resends once, after ``delay_between_retries``, a connection error, 429 or 5xx, and never a timeout".
"""

import json
from typing import Any

import httpx
import litellm
import openai
import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

from agno.models.message import Message
from agno.tools.function import Function

from digitalkin.community.agno.safe_litellm import ModelCallError, SafeLiteLLM
from digitalkin.community.litellm import LiteLLMRegistry
from digitalkin.models.events import ModelInfo, RunErrorCode
from tests.community.litellm.litellm_proxy_catalogue import ProxyCatalogue

pytestmark = [pytest.mark.comp_community, pytest.mark.wire]


class _Proxy:
    """The proxy's ``/chat/completions``: one scripted HTTP answer per request, each request kept as sent."""

    def __init__(self, *answers: httpx.Response | Exception) -> None:
        self.answers = list(answers)
        self.bodies: list[dict[str, Any]] = []

    def _answer(self, request: httpx.Request) -> httpx.Response:
        self.bodies.append(json.loads(request.content))
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def acompletion(self, **kwargs: Any) -> Any:
        client = openai.AsyncOpenAI(
            api_key="sk-test",
            base_url="http://proxy.test/v1",
            http_client=httpx.AsyncClient(transport=httpx.MockTransport(self._answer)),
            max_retries=0,
        )
        return await litellm.acompletion(**{
            **kwargs,
            "model": "litellm_proxy/gpt-5",
            "client": client,
            "api_key": "sk-test",
            "api_base": "http://proxy.test/v1",
            "num_retries": 0,
        })

    @staticmethod
    def error(status: int, message: str, kind: str = "None", code: str | None = None) -> httpx.Response:
        """Build the proxy's ``ProxyException`` answer."""
        error = {"message": message, "type": kind, "param": None, "code": code or str(status)}
        return httpx.Response(status, json={"error": error})

    @staticmethod
    def reply(text: str, prompt_tokens: int = 11, headers: dict[str, str] | None = None) -> httpx.Response:
        return httpx.Response(
            200,
            headers=headers,
            json={
                "id": "chatcmpl-1",
                "object": "chat.completion",
                "created": 0,
                "model": "gpt-5",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": text}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": 2, "total_tokens": prompt_tokens + 2},
            },
        )

    @staticmethod
    def stream(
        *texts: str, response_id: str = "chatcmpl-1", model: str = "gpt-5", headers: dict[str, str] | None = None
    ) -> httpx.Response:
        """Build an SSE answer, one chunk per text then the ``finish_reason`` chunk litellm requires before ``[DONE]``.

        ``model`` is what the proxy stamps on every chunk.
        """
        base = {"id": response_id, "object": "chat.completion.chunk", "created": 0, "model": model}
        frames = "".join(
            f"data: {json.dumps({**base, 'choices': [choice]})}\n\n"
            for choice in [
                *(
                    {"index": 0, "delta": {"role": "assistant", "content": text}, "finish_reason": None}
                    for text in texts
                ),
                {"index": 0, "delta": {}, "finish_reason": "stop"},
            ]
        )
        return httpx.Response(
            200,
            content=f"{frames}data: [DONE]\n\n".encode(),
            headers={"content-type": "text/event-stream", **(headers or {})},
        )

    def model(self, model_id: str = "gpt-5", **kwargs: Any) -> SafeLiteLLM:
        model = SafeLiteLLM(id=model_id, append_trailing_user_message=False, delay_between_retries=0, **kwargs)
        model.get_client = lambda: self  # type: ignore[method-assign]
        return model


_OVERLOADED = "litellm.InternalServerError: AnthropicException - Overloaded. Handle with `litellm.InternalServerError`."
_BUDGET = "Budget has been exceeded! Current cost: 10.2, Max budget: 10.0"

# (status, message, proxy error type, proxy error code) -> (documented code, requests sent)
_TABLE = [
    pytest.param(
        400, "tools.0.custom.input_schema: invalid", "invalid_request_error", None, "MODEL_REQUEST_INVALID", 1, id="400"
    ),
    pytest.param(
        400,
        "litellm.BadRequestError: AnthropicException - prompt is too long: 250000 tokens > 200000 maximum",
        "invalid_request_error",
        None,
        "MODEL_CONTEXT_LENGTH_EXCEEDED",
        1,
        id="400-overflow-by-text",
    ),
    pytest.param(
        400,
        "This model's maximum context length is 128000 tokens. However, your messages resulted in 130000 tokens.",
        "invalid_request_error",
        "context_length_exceeded",
        "MODEL_CONTEXT_LENGTH_EXCEEDED",
        1,
        id="400-overflow-by-code",
    ),
    pytest.param(
        400,
        'litellm.BadRequestError: BedrockException - {"message":"Input is too long for requested model."}',
        "invalid_request_error",
        None,
        "MODEL_CONTEXT_LENGTH_EXCEEDED",
        1,
        id="400-overflow-bedrock-wording",
    ),
    pytest.param(
        400,
        "litellm.ContentPolicyViolationError: The response was filtered due to the prompt triggering "
        "Azure OpenAI's content management policy.",
        "invalid_request_error",
        None,
        "MODEL_CONTENT_FILTERED",
        1,
        id="400-content-policy",
    ),
    pytest.param(
        401,
        "Authentication Error, Invalid proxy server token passed.",
        "auth_error",
        None,
        "MODEL_AUTHENTICATION_FAILED",
        1,
        id="401",
    ),
    pytest.param(
        402,
        "Payment required: the organisation has no credit left.",
        "payment_required",
        None,
        "MODEL_BUDGET_EXCEEDED",
        1,
        id="402",
    ),
    pytest.param(
        403,
        "Access denied: team not allowed to access model gpt-5.",
        "auth_error",
        None,
        "MODEL_PERMISSION_DENIED",
        1,
        id="403",
    ),
    pytest.param(404, "litellm.NotFoundError: model gpt-5 not found", "None", None, "MODEL_NOT_FOUND", 1, id="404"),
    pytest.param(408, "litellm.Timeout: request timed out after 120s", "None", None, "MODEL_TIMEOUT", 1, id="408"),
    pytest.param(
        422, "messages.0.content: field required", "invalid_request_error", None, "MODEL_REQUEST_INVALID", 1, id="422"
    ),
    pytest.param(
        422,
        _BUDGET,
        "budget_exceeded",
        None,
        "MODEL_BUDGET_EXCEEDED",
        1,
        id="422-budget-spent",
    ),
    pytest.param(
        429, "litellm.RateLimitError: rate limit reached for gpt-5", "None", None, "MODEL_RATE_LIMITED", 2, id="429"
    ),
    pytest.param(500, "litellm.InternalServerError: upstream error", "None", None, "MODEL_UNAVAILABLE", 2, id="500"),
    pytest.param(500, _OVERLOADED, "None", None, "MODEL_OVERLOADED", 2, id="500-overloaded"),
    pytest.param(502, "Bad Gateway", "None", None, "MODEL_UNAVAILABLE", 2, id="502"),
    pytest.param(
        503, "litellm.ServiceUnavailableError: no healthy deployment", "None", None, "MODEL_UNAVAILABLE", 2, id="503"
    ),
    pytest.param(504, "Gateway Time-out", "None", None, "MODEL_TIMEOUT", 1, id="504"),
    pytest.param(
        520,
        "Web server returned an unknown error",
        "None",
        None,
        "MODEL_UNAVAILABLE",
        2,
        id="520",
    ),
    pytest.param(529, _OVERLOADED, "None", None, "MODEL_OVERLOADED", 2, id="529"),
]


@pytest.mark.wire
@pytest.mark.contract
class TestStatusTable:
    """One row per answer of the proxy: the code a consumer switches on, and how many times it was asked."""

    @pytest.mark.parametrize(("status", "message", "kind", "code", "expected", "requests"), _TABLE)
    async def test_a_refused_request_gets_its_documented_code(
        self, status: int, message: str, kind: str, code: str | None, expected: str, requests: int
    ) -> None:
        refusal = _Proxy.error(status, message, kind, code)
        proxy = _Proxy(refusal, refusal, _Proxy.reply("never reached"))
        with pytest.raises(ModelCallError) as raised:
            await proxy.model().ainvoke([Message(role="user", content="hi")], Message(role="assistant"))
        assert (raised.value.code, len(proxy.bodies)) == (RunErrorCode[expected], requests)
        assert raised.value.type == expected, "agno reads `type` to fill the event's error_type"
        assert message in str(raised.value), "the provider's own text is kept for the operator"

    @pytest.mark.parametrize(("status", "message", "kind", "code", "expected", "requests"), _TABLE)
    async def test_a_refused_stream_gets_the_same_code(
        self, status: int, message: str, kind: str, code: str | None, expected: str, requests: int
    ) -> None:
        refusal = _Proxy.error(status, message, kind, code)
        proxy = _Proxy(refusal, refusal, _Proxy.stream("never reached"))
        with pytest.raises(ModelCallError) as raised:
            async for _ in proxy.model().ainvoke_stream(
                [Message(role="user", content="hi")], Message(role="assistant")
            ):
                pass
        assert (raised.value.code, len(proxy.bodies)) == (RunErrorCode[expected], requests)
        assert all(body["stream"] is True for body in proxy.bodies)


@pytest.mark.wire
@pytest.mark.idempotency
class TestResend:
    @pytest.mark.parametrize("status", [429, 500, 502, 503])
    async def test_a_transient_answer_is_asked_again_with_the_same_body(self, status: int) -> None:
        proxy = _Proxy(_Proxy.error(status, "try later"), _Proxy.reply("Recovered"))
        messages = [Message(role="system", content="Be brief."), Message(role="user", content="hi")]
        response = await proxy.model().ainvoke(messages, Message(role="assistant"))
        assert response.content == "Recovered"
        assert len(proxy.bodies) == 2
        assert proxy.bodies[0] == proxy.bodies[1]
        assert proxy.bodies[0]["messages"] == [
            {"role": "system", "content": "Be brief."},
            {"role": "user", "content": "hi"},
        ]

    @pytest.mark.parametrize(
        "failure",
        [httpx.ConnectError("connection refused"), httpx.RemoteProtocolError("peer closed connection")],
        ids=["refused", "closed"],
    )
    async def test_a_connection_failure_is_asked_again_once(self, failure: Exception) -> None:
        proxy = _Proxy(failure, _Proxy.reply("Recovered"))
        response = await proxy.model().ainvoke([Message(role="user", content="hi")], Message(role="assistant"))
        assert response.content == "Recovered"
        assert len(proxy.bodies) == 2

    async def test_a_connection_that_stays_down_is_reported_unavailable(self) -> None:
        down = httpx.ConnectError("connection refused")
        proxy = _Proxy(down, down, _Proxy.reply("never reached"))
        with pytest.raises(ModelCallError) as raised:
            await proxy.model().ainvoke([Message(role="user", content="hi")], Message(role="assistant"))
        assert (raised.value.code, len(proxy.bodies)) == (RunErrorCode.MODEL_UNAVAILABLE, 2)

    @pytest.mark.parametrize(
        "failure",
        [httpx.ReadTimeout("read timed out"), httpx.ConnectTimeout("connect timed out")],
        ids=["read", "connect"],
    )
    async def test_a_client_side_timeout_is_not_asked_again(self, failure: Exception) -> None:
        proxy = _Proxy(failure, _Proxy.reply("never reached"))
        with pytest.raises(ModelCallError) as raised:
            await proxy.model().ainvoke([Message(role="user", content="hi")], Message(role="assistant"))
        assert (raised.value.code, len(proxy.bodies)) == (RunErrorCode.MODEL_TIMEOUT, 1)

    async def test_a_spent_budget_answered_429_is_not_hammered(self) -> None:
        """``litellm.budget_exceeded_status_code = 429`` is the proxy's documented way back to the old status."""
        refusal = _Proxy.error(429, _BUDGET, "budget_exceeded")
        proxy = _Proxy(refusal, refusal, _Proxy.reply("never reached"))
        with pytest.raises(ModelCallError) as raised:
            await proxy.model().ainvoke([Message(role="user", content="hi")], Message(role="assistant"))
        assert (raised.value.code, len(proxy.bodies)) == (RunErrorCode.MODEL_BUDGET_EXCEEDED, 1)


@pytest.mark.wire
class TestAnswer:
    async def test_the_reply_and_its_usage_are_read_off_the_body(self) -> None:
        proxy = _Proxy(_Proxy.reply("Bonjour", prompt_tokens=46_996))
        response = await proxy.model().ainvoke([Message(role="user", content="hi")], Message(role="assistant"))
        assert response.content == "Bonjour"
        assert response.response_usage is not None
        assert (response.response_usage.input_tokens, response.response_usage.output_tokens) == (46_996, 2)

    async def test_a_tool_call_turn_goes_out_without_an_empty_content(self) -> None:
        """The bytes on the wire, not the list the model built: nothing after the formatter re-adds the field."""
        call = {"id": "call_1", "type": "function", "function": {"name": "get_weather", "arguments": "{}"}}
        proxy = _Proxy(_Proxy.reply("Sunny."))
        await proxy.model().ainvoke(
            [
                Message(role="user", content="Weather in Paris?"),
                Message(role="assistant", content=None, tool_calls=[call]),
                Message(role="tool", content="", tool_call_id="call_1", name="get_weather"),
            ],
            Message(role="assistant"),
        )
        assert proxy.bodies[0]["messages"] == [
            {"role": "user", "content": "Weather in Paris?"},
            {"role": "assistant", "tool_calls": [call]},
            {"role": "tool", "content": "", "tool_call_id": "call_1", "name": "get_weather"},
        ]

    async def test_tool_definitions_go_out_in_the_form_every_provider_accepts(self) -> None:
        """Agno's persistence fields and pydantic's ``oneOf`` + ``discriminator`` never reach the proxy."""
        get = {"type": "object", "properties": {"action": {"const": "get"}, "kin_id": {"type": "string"}}}
        search = {"type": "object", "properties": {"action": {"const": "search"}}}
        parameters = {
            "type": "object",
            "properties": {
                "action": {
                    "oneOf": [get, search],
                    "discriminator": {"propertyName": "action", "mapping": {"get": "#/g", "search": "#/s"}},
                }
            },
            "required": ["action"],
        }
        function = Function(
            name="kins_manager",
            description="Manage kins.",
            parameters=parameters,
            requires_confirmation=False,
            approval_type="audit",
        )
        proxy = _Proxy(_Proxy.reply("Done."))
        model = proxy.model()

        await model.ainvoke(
            [Message(role="user", content="hi")], Message(role="assistant"), tools=model._format_tools([function])
        )

        assert proxy.bodies[0]["tools"] == [
            {
                "type": "function",
                "function": {
                    "name": "kins_manager",
                    "description": "Manage kins.",
                    "parameters": {
                        "type": "object",
                        "properties": {"action": {"anyOf": [get, search]}},
                        "required": ["action"],
                    },
                },
            }
        ]


@pytest.mark.wire
class TestServedModel:
    """The proxy names the group that answered only in its headers; the body's ``model`` is the requested one."""

    _KEY = ModelInfo.PROVIDER_DATA_KEY

    @staticmethod
    async def _deltas(model: SafeLiteLLM) -> list[tuple[str | None, dict[str, Any] | None]]:
        return [
            (delta.content, delta.provider_data)
            async for delta in model.ainvoke_stream([Message(role="user", content="hi")], Message(role="assistant"))
        ]

    async def test_a_fallback_is_reported_on_the_first_delta_of_each_call_only(self) -> None:
        fallback = {"x-litellm-model-group": "claude-sonnet-4.5", "x-litellm-attempted-fallbacks": "1"}
        proxy = _Proxy(
            _Proxy.stream("Bon", "jour", response_id="chatcmpl-a", model="claude-opus-4-5", headers=fallback),
            _Proxy.stream(
                "Re",
                response_id="chatcmpl-b",
                model="claude-opus-4-5",
                headers={"x-litellm-model-group": "claude-opus-4-5"},
            ),
        )
        model = proxy.model("claude-opus-4-5")

        first, second = await self._deltas(model), await self._deltas(model)

        served = {self._KEY: {"name": "claude-sonnet-4.5", "requested_name": "claude-opus-4-5"}}
        assert [d for d in first if d[0] is not None] == [("Bon", served), ("jour", None)]
        assert [data for content, data in first if content is None] == [None] * (len(first) - 2)
        assert second[0] == ("Re", {self._KEY: {"name": "claude-opus-4-5", "requested_name": None}})
        assert [data for _, data in second[1:]] == [None] * (len(second) - 1)

    async def test_a_completion_reports_the_served_group(self) -> None:
        proxy = _Proxy(_Proxy.reply("Bonjour", headers={"x-litellm-model-group": "claude-sonnet-4.5"}))

        response = await proxy.model("claude-opus-4-5").ainvoke(
            [Message(role="user", content="hi")], Message(role="assistant")
        )

        assert response.provider_data == {self._KEY: {"name": "claude-sonnet-4.5", "requested_name": "claude-opus-4-5"}}

    async def test_a_stream_naming_only_its_deployment_is_resolved_through_the_model_info_read(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Proxies before litellm 1.88 stream ``x-litellm-model-id`` only; the group comes from ``/model/info``."""
        catalogue = ProxyCatalogue(
            monkeypatch,
            [
                ProxyCatalogue.row("claude-opus-4-5", deployment="dep-opus"),
                ProxyCatalogue.row("claude-sonnet-4.5", deployment="dep-sonnet-eu"),
                ProxyCatalogue.row("claude-sonnet-4.5", deployment="dep-sonnet-us"),
            ],
        )
        registry = catalogue.registry()
        await registry.initialize_many(["claude-opus-4-5"])
        monkeypatch.setattr(LiteLLMRegistry, "_shared", registry)
        proxy = _Proxy(
            _Proxy.stream("a", response_id="chatcmpl-c", headers={"x-litellm-model-id": "dep-sonnet-us"}),
            _Proxy.stream("b", response_id="chatcmpl-d", headers={"x-litellm-model-id": "dep-opus"}),
            _Proxy.stream("c", response_id="chatcmpl-e", headers={"x-litellm-model-id": "dep-added-later"}),
        )
        model = proxy.model("claude-opus-4-5")

        reports = [(await self._deltas(model))[0][1] for _ in range(3)]

        assert reports == [
            {self._KEY: {"name": "claude-sonnet-4.5", "requested_name": "claude-opus-4-5"}},
            {self._KEY: {"name": "claude-opus-4-5", "requested_name": None}},
            None,
        ]
        assert len(catalogue.requests) == 1

    async def test_no_proxy_header_reports_nothing(self) -> None:
        proxy = _Proxy(_Proxy.stream("a", "b", response_id="chatcmpl-f"))

        deltas = await self._deltas(proxy.model("claude-opus-4-5"))

        assert [data for _, data in deltas] == [None] * len(deltas)
