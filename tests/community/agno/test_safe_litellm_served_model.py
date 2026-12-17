"""SafeLiteLLM reports which proxy model group answered a call.

The LiteLLM proxy may serve a call from a fallback group. It says so in its response headers
(``x-litellm-model-group``; ``x-litellm-model-id`` alone on a stream before litellm 1.88), which
litellm keeps in ``_hidden_params["additional_headers"]`` with an ``llm_provider-`` prefix. On a
stream the proxy restamps every chunk's ``model`` with the requested group, so the headers are the
signal, or, when an SSE keepalive ping sent the headers before the router chose a deployment, the
``provider_specific_fields["litellm_served_model"]`` its stream hook writes in the first delta.
``test_safe_litellm_wire.py`` reads the same headers off real HTTP answers.
"""

import asyncio
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from litellm.types.utils import Delta, Message, ModelResponse, ModelResponseStream, StreamingChoices, Usage

from digitalkin.community.agno.safe_litellm import SafeLiteLLM
from digitalkin.community.litellm import LiteLLMRegistry
from digitalkin.models.events import ModelInfo
from tests.community.litellm.litellm_proxy_catalogue import ProxyCatalogue

pytestmark = [pytest.mark.comp_community]

_KEY = ModelInfo.PROVIDER_DATA_KEY
_GROUP = "llm_provider-x-litellm-model-group"
_DEPLOYMENT = "llm_provider-x-litellm-model-id"
_FALLBACKS = "llm_provider-x-litellm-attempted-fallbacks"
FALLBACK = {_KEY: {"name": "claude-sonnet-4.5", "requested_name": "claude-opus-4-5"}}
DIRECT = {_KEY: {"name": "claude-opus-4-5", "requested_name": None}}


def _chunk(headers: dict[str, Any], content: str | None = "ans", response_id: str | None = None) -> ModelResponseStream:
    # The once-per-call guard is a ContextVar that outlives a sync test: a fresh id unless one is given.
    chunk = ModelResponseStream(
        id=response_id or f"chatcmpl-{uuid.uuid4()}",
        model="claude-opus-4-5",  # what the proxy restamps, fallback or not
        choices=[StreamingChoices(index=0, delta=Delta(role="assistant", content=content))],
    )
    chunk._hidden_params = {"additional_headers": headers}
    return chunk


def _completion(headers: dict[str, Any]) -> ModelResponse:
    response = ModelResponse(
        model="claude-opus-4-5",
        choices=[{"index": 0, "message": Message(role="assistant", content="answer"), "finish_reason": "stop"}],
        usage=Usage(prompt_tokens=1, completion_tokens=1, total_tokens=2),
    )
    response._hidden_params = {"additional_headers": headers}
    return response


@pytest.fixture
async def registry(monkeypatch: pytest.MonkeyPatch) -> LiteLLMRegistry:
    """The shared registry after one real ``/model/info`` read listing both groups' deployments."""
    catalogue = ProxyCatalogue(
        monkeypatch,
        [
            ProxyCatalogue.row("claude-sonnet-4.5", deployment="dep-sonnet"),
            ProxyCatalogue.row("claude-opus-4-5", deployment="dep-opus"),
        ],
    )
    registry = catalogue.registry()
    await registry.initialize_many(["claude-opus-4-5"])
    monkeypatch.setattr(LiteLLMRegistry, "_shared", registry)
    return registry


_HEADERS = [
    pytest.param({_GROUP: "claude-sonnet-4.5", _FALLBACKS: "1"}, FALLBACK, id="fallback"),
    pytest.param({_GROUP: "claude-opus-4-5", _FALLBACKS: "0"}, DIRECT, id="requested-group-answered"),
    pytest.param({_GROUP: "claude-sonnet-4.5", _FALLBACKS: "0"}, FALLBACK, id="group-decides-not-the-count"),
    pytest.param({_GROUP: "claude-sonnet-4.5", _FALLBACKS: "n/a"}, FALLBACK, id="unreadable-count"),
    pytest.param({_DEPLOYMENT: "dep-sonnet"}, FALLBACK, id="deployment-of-another-group"),
    pytest.param({_DEPLOYMENT: "dep-opus"}, DIRECT, id="deployment-of-the-requested-group"),
    pytest.param({_GROUP: "claude-opus-4-5", _DEPLOYMENT: "dep-sonnet"}, DIRECT, id="group-header-wins"),
    pytest.param({_GROUP: "", _DEPLOYMENT: "dep-sonnet"}, FALLBACK, id="empty-group-header"),
    pytest.param({_DEPLOYMENT: "dep-unlisted"}, None, id="unknown-deployment"),
    pytest.param({_FALLBACKS: "1"}, None, id="count-only"),
    pytest.param({}, None, id="no-proxy-header"),
]


@pytest.mark.unit
class TestServedModelHeaders:
    @pytest.mark.parametrize(("headers", "expected"), _HEADERS)
    @pytest.mark.usefixtures("registry")
    def test_a_streamed_chunk(self, headers: dict[str, Any], expected: dict | None) -> None:
        parsed = SafeLiteLLM(id="claude-opus-4-5")._parse_provider_response_delta(_chunk(headers))

        assert parsed.provider_data == expected

    @pytest.mark.parametrize(("headers", "expected"), _HEADERS)
    @pytest.mark.usefixtures("registry")
    def test_a_completion(self, headers: dict[str, Any], expected: dict | None) -> None:
        parsed = SafeLiteLLM(id="claude-opus-4-5")._parse_provider_response(_completion(headers))

        assert (parsed.provider_data, parsed.content) == (expected, "answer")

    @pytest.mark.parametrize(
        "hidden",
        [None, {}, {"additional_headers": None}, {"additional_headers": ["x-litellm-model-group"]}],
        ids=["none", "empty", "null-headers", "list-headers"],
    )
    def test_hidden_params_without_a_header_dict_report_nothing(self, hidden: Any) -> None:
        chunk = _chunk({})
        chunk._hidden_params = hidden

        assert SafeLiteLLM(id="claude-opus-4-5")._parse_provider_response_delta(chunk).provider_data is None

    @pytest.mark.parametrize(
        ("served", "expected"),
        [
            pytest.param({"model_group": None, "model_id": "dep-sonnet"}, FALLBACK, id="fallback-deployment"),
            pytest.param({"model_group": "claude-opus-4-5", "model_id": "dep-opus"}, DIRECT, id="requested-group"),
        ],
    )
    @pytest.mark.usefixtures("registry")
    def test_a_chunk_sent_after_a_keepalive_ping_reports_the_group_its_body_names(
        self, served: dict[str, Any], expected: dict
    ) -> None:
        chunk = _chunk({})
        chunk.choices[0].delta.provider_specific_fields = {"litellm_served_model": served}

        assert SafeLiteLLM(id="claude-opus-4-5")._parse_provider_response_delta(chunk).provider_data == expected


@pytest.mark.lifecycle
class TestOncePerCall:
    def test_only_the_first_chunk_of_a_call_reports_and_the_next_call_reports_again(self) -> None:
        model, call = SafeLiteLLM(id="claude-opus-4-5"), f"chatcmpl-{uuid.uuid4()}"
        headers = {_GROUP: "claude-sonnet-4.5"}

        reports = [
            model._parse_provider_response_delta(_chunk(headers, response_id=call)).provider_data,
            model._parse_provider_response_delta(_chunk(headers, response_id=call)).provider_data,
            model._parse_provider_response_delta(_chunk({_GROUP: "claude-opus-4-5"})).provider_data,
        ]

        assert reports == [FALLBACK, None, DIRECT]

    def test_a_tool_only_delta_still_reports(self) -> None:
        """A call that only requests tools has no text delta; its first chunk still names the model."""
        parsed = SafeLiteLLM(id="claude-opus-4-5")._parse_provider_response_delta(
            _chunk({_GROUP: "claude-sonnet-4.5"}, content=None)
        )

        assert parsed.provider_data == FALLBACK

    @pytest.mark.concurrency
    async def test_two_calls_streaming_at_once_on_one_model_each_report_once(self) -> None:
        """Interleaved chunks of two tasks: a guard shared by the tasks would report each call twice."""
        model = SafeLiteLLM(id="claude-opus-4-5")
        a_started, b_started, a_done = asyncio.Event(), asyncio.Event(), asyncio.Event()
        call_a, call_b = f"chatcmpl-{uuid.uuid4()}", f"chatcmpl-{uuid.uuid4()}"

        def parse(call: str, group: str) -> dict | None:
            return model._parse_provider_response_delta(_chunk({_GROUP: group}, response_id=call)).provider_data

        async def first() -> list[dict | None]:
            reports = [parse(call_a, "claude-sonnet-4.5")]
            a_started.set()
            await b_started.wait()
            reports.append(parse(call_a, "claude-sonnet-4.5"))
            a_done.set()
            return reports

        async def second() -> list[dict | None]:
            await a_started.wait()
            reports = [parse(call_b, "claude-opus-4-5")]
            b_started.set()
            await a_done.wait()
            reports.append(parse(call_b, "claude-opus-4-5"))
            return reports

        assert await asyncio.gather(first(), second()) == [[FALLBACK, None], [DIRECT, None]]


class _StreamWithoutProperty(ModelResponseStream):
    """A chunk as litellm before the ``hidden_params`` property (1.88) builds it."""

    @property
    def hidden_params(self) -> dict:  # type: ignore[override]
        msg = "hidden_params"
        raise AttributeError(msg)


@pytest.mark.regression
class TestOlderLitellm:
    def test_a_chunk_without_the_hidden_params_property_is_read(self) -> None:
        """Reading the public property crashed every streamed run on litellm 1.88."""
        chunk = _StreamWithoutProperty(
            id=f"chatcmpl-{uuid.uuid4()}",
            model="claude-opus-4-5",
            choices=[StreamingChoices(index=0, delta=Delta(role="assistant", content="ans"))],
        )
        chunk._hidden_params = {"additional_headers": {_GROUP: "claude-sonnet-4.5", _FALLBACKS: "1"}}

        parsed = SafeLiteLLM(id="claude-opus-4-5")._parse_provider_response_delta(chunk)

        assert parsed.provider_data == FALLBACK


@pytest.fixture(autouse=True)
def _fresh_shared_registry(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Each test resolves deployments against its own registry, never one another test left shared."""
    monkeypatch.setattr(LiteLLMRegistry, "_shared", None)
    return
