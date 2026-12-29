"""LiteLLM cost-tracking callback: which mission pays, at which model's price, for which tokens.

The billing tests drive a real ``litellm.acompletion`` against the proxy's HTTP answers (httpx mock
transport), so the callback receives what litellm really hands it: the ``kwargs`` shape, the
aggregated ``Usage`` of a stream, the ``llm_provider-`` prefixed proxy headers. Prices come from a
real ``/model/info`` read (per token, as the proxy reports them).
"""

import asyncio
import json
import logging
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import httpx
import litellm
import openai
import pytest
from litellm.integrations.custom_logger import CustomLogger
from litellm.types.utils import ModelResponse, Usage
from pydantic import BaseModel

from digitalkin.community.litellm import LLM_COST_CONFIG, CostRegistry, CostTrackingLogger, LiteLLMRegistry, ModelParser
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.services.cost.default_cost import DefaultCost
from tests.community.litellm.litellm_proxy_catalogue import ProxyCatalogue

pytestmark = [pytest.mark.comp_community]

# A first Claude turn seen on magicbox: 15,421 tokens written to the cache, 600 read, 4 left uncached.
CLAUDE_TURN = {
    "prompt_tokens": 16_025,
    "completion_tokens": 1_204,
    "total_tokens": 17_229,
    "prompt_tokens_details": {"cached_tokens": 600, "cache_creation_tokens": 15_421},
    "completion_tokens_details": {"reasoning_tokens": 380},
}


class Recorder:
    """The mission's cost service, as the outside boundary: every ``add`` it receives, in order."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, float]] = []

    async def add(self, name: str, category: str, amount: float) -> None:
        self.calls.append((name, category, amount))


class _Done(CustomLogger):
    """Registered after the cost logger: litellm awaits its callbacks in order, so this one runs last."""

    def __init__(self) -> None:
        super().__init__()
        self.event = asyncio.Event()

    async def async_log_success_event(self, kwargs: Any, response_obj: Any, start_time: Any, end_time: Any) -> None:
        self.event.set()


class _ProxyChat:
    """The proxy's ``/chat/completions`` behind the real litellm and openai clients."""

    def __init__(self, done: _Done) -> None:
        self.done = done

    async def call(
        self,
        usage: dict[str, Any],
        *,
        mission_id: Any = "mission-1",
        model: str = "claude-opus-4-5",
        headers: dict[str, str] | None = None,
        stream: bool = False,
        served: dict[str, Any] | None = None,
    ) -> None:
        """Make one proxied call carrying the metadata ``SafeLiteLLM.from_spec`` sets, then await its callbacks.

        ``served`` is what the proxy's stream hook writes in the first delta's
        ``provider_specific_fields["litellm_served_model"]``.
        """

        def answer(_: httpx.Request) -> httpx.Response:
            base = {"id": "chatcmpl-1", "created": 0, "model": model}
            if not stream:
                message = {"role": "assistant", "content": "Bonjour"}
                return httpx.Response(
                    200,
                    headers=headers,
                    json={
                        **base,
                        "object": "chat.completion",
                        "choices": [{"index": 0, "message": message, "finish_reason": "stop"}],
                        "usage": usage,
                    },
                )
            chunk = {**base, "object": "chat.completion.chunk"}
            first = {"role": "assistant", "content": "Bon"}
            if served is not None:
                first["provider_specific_fields"] = {"litellm_served_model": served}
            frames = [
                {**chunk, "choices": [{"index": 0, "delta": first, "finish_reason": None}]},
                {
                    **chunk,
                    "choices": [{"index": 0, "delta": {"content": "jour"}, "finish_reason": "stop"}],
                    "usage": usage,
                },
            ]
            body = "".join(f"data: {json.dumps(f)}\n\n" for f in frames) + "data: [DONE]\n\n"
            return httpx.Response(
                200, content=body.encode(), headers={"content-type": "text/event-stream", **(headers or {})}
            )

        client = openai.AsyncOpenAI(
            api_key="sk-test",
            base_url="http://proxy.test/v1",
            http_client=httpx.AsyncClient(transport=httpx.MockTransport(answer)),
            max_retries=0,
        )
        self.done.event.clear()
        response = await litellm.acompletion(
            model=f"litellm_proxy/{model}",
            messages=[{"role": "user", "content": "hi"}],
            client=client,
            api_key="sk-test",
            api_base="http://proxy.test/v1",
            stream=stream,
            stream_options={"include_usage": True} if stream else None,
            metadata={CostTrackingLogger.MISSION_METADATA_KEY: mission_id} if mission_id is not None else None,
        )
        if stream:
            async for _ in response:  # type: ignore[union-attr]
                pass
        await asyncio.wait_for(self.done.event.wait(), 5)


@pytest.fixture
def proxy(monkeypatch: pytest.MonkeyPatch) -> _ProxyChat:
    """Litellm's callback lists hold only the cost logger then the end marker, restored after the test."""
    for name in (
        "callbacks",
        "success_callback",
        "failure_callback",
        "input_callback",
        "_async_success_callback",
        "_async_failure_callback",
    ):
        monkeypatch.setattr(litellm, name, [])
    CostTrackingLogger.register()
    done = _Done()
    litellm.callbacks = [*litellm.callbacks, done]
    return _ProxyChat(done)


@pytest.fixture
async def catalogue(monkeypatch: pytest.MonkeyPatch) -> LiteLLMRegistry:
    """The shared registry after one real ``/model/info`` read; prices per token, as the proxy lists them."""
    rows = [
        ProxyCatalogue.row(
            "claude-opus-4-5",
            model="anthropic/claude-opus-4-5",
            deployment="dep-opus",
            input_cost_per_token=5e-06,
            output_cost_per_token=2.5e-05,
            cache_read_input_token_cost=5e-07,
            cache_creation_input_token_cost=6.25e-06,
        ),
        ProxyCatalogue.row(
            "claude-sonnet-4-5",
            model="vertex_ai/claude-sonnet-4-5",
            deployment="dep-sonnet-eu",
            cache_read_input_token_cost=3e-07,
            cache_creation_input_token_cost=3.75e-06,
        ),
        ProxyCatalogue.row(
            "claude-sonnet-4-5",
            model="vertex_ai/claude-sonnet-4-5",
            deployment="dep-sonnet-us",
            cache_read_input_token_cost=3e-07,
            cache_creation_input_token_cost=3.75e-06,
        ),
        ProxyCatalogue.row(
            "gpt-5-mini", model="openai/gpt-5-mini", input_cost_per_token=2.5e-07, output_cost_per_token=2e-06
        ),
    ]
    registry = ProxyCatalogue(monkeypatch, rows).registry()
    await registry.initialize()
    LiteLLMRegistry._shared = registry  # the litellm conftest resets it after the test
    return registry


@pytest.fixture
def logged() -> Iterator[list[logging.LogRecord]]:
    """Every WARNING and above the SDK logger emits, once each, whatever its propagation.

    Yields:
        The records, in emission order.
    """
    records: list[logging.LogRecord] = []
    handler = logging.Handler(logging.WARNING)
    handler.emit = records.append  # type: ignore[method-assign]
    sdk_logger = logging.getLogger("digitalkin")
    sdk_logger.addHandler(handler)
    yield records
    sdk_logger.removeHandler(handler)


@pytest.fixture
def mission() -> Iterator[Recorder]:
    cost = Recorder()
    CostRegistry.register("mission-1", cost, 1)  # type: ignore[arg-type]
    yield cost
    CostRegistry.unregister("mission-1", cost)  # type: ignore[arg-type]


def _credit(tokens: int, price_per_million: str, multiplier: str = "1") -> float:
    return float(Decimal(tokens) * Decimal(price_per_million) / Decimal(20_000) * Decimal(multiplier))


@pytest.mark.wire
@pytest.mark.usefixtures("catalogue")
class TestBillingThroughLitellm:
    @pytest.mark.parametrize("stream", [False, True], ids=["completion", "stream"])
    async def test_each_token_category_is_booked_once_at_its_own_price(self, proxy: _ProxyChat, stream: bool) -> None:
        """Booked into the real local cost strategy, which refuses a category ``LLM_COST_CONFIG`` lacks."""
        cost = DefaultCost("mission-1", "setup-1", "setup-version-1", LLM_COST_CONFIG)
        CostRegistry.register("mission-1", cost, 1.15)
        try:
            await proxy.call(CLAUDE_TURN, stream=stream)
        finally:
            CostRegistry.unregister("mission-1", cost)

        booked = [(c.name, c.cost_type.name, c.quantity, c.rate) for c in await cost.get_filtered()]
        assert booked == [
            ("llm_input_tokens", "TOKEN_INPUT", _credit(4, "5", "1.15"), 1.3),
            ("llm_output_tokens", "TOKEN_OUTPUT", _credit(824, "25", "1.15"), 1.3),
            ("llm_reasoning_tokens", "TOKEN_OUTPUT", _credit(380, "25", "1.15"), 1.3),
            ("llm_cached_tokens", "TOKEN_INPUT", _credit(600, "0.5", "1.15"), 1.3),
            ("llm_cache_creation_tokens", "TOKEN_INPUT", _credit(15_421, "6.25", "1.15"), 1.3),
        ]
        assert booked[4][2] == 5.541921875, "15,421 written tokens at $6.25/M, x1.15, at 0.02 EUR a credit"  # ruff: ignore[float-equality-comparison] - exact Decimal arithmetic, converted to float once

    async def test_a_fallback_is_billed_at_the_served_groups_price(self, proxy: _ProxyChat, mission: Recorder) -> None:
        await proxy.call(
            {"prompt_tokens": 20_000, "completion_tokens": 0, "total_tokens": 20_000},
            headers={"x-litellm-model-group": "claude-sonnet-4-5", "x-litellm-attempted-fallbacks": "1"},
        )

        assert mission.calls == [("llm_input_tokens", "chatbot_input", 3.0)]

    async def test_a_stream_naming_only_its_deployment_is_billed_at_its_groups_price(
        self, proxy: _ProxyChat, mission: Recorder
    ) -> None:
        """A proxy before litellm 1.88 streams ``x-litellm-model-id`` alone; the second deployment is the decisive one."""
        await proxy.call(
            {"prompt_tokens": 20_000, "completion_tokens": 0, "total_tokens": 20_000},
            headers={"x-litellm-model-id": "dep-sonnet-us"},
            stream=True,
        )

        assert mission.calls == [("llm_input_tokens", "chatbot_input", 3.0)]

    async def test_a_stream_without_headers_is_billed_at_the_group_its_body_names(
        self, proxy: _ProxyChat, mission: Recorder
    ) -> None:
        """A first token after the proxy's SSE keepalive ping leaves no header; its stream hook names the deployment."""
        await proxy.call(
            {"prompt_tokens": 20_000, "completion_tokens": 0, "total_tokens": 20_000},
            stream=True,
            served={"model_group": None, "model_id": "dep-sonnet-us"},
        )

        assert mission.calls == [("llm_input_tokens", "chatbot_input", 3.0)]

    @pytest.mark.parametrize(
        "headers",
        [{"x-litellm-model-group": "claude-haiku-9"}, {"x-litellm-model-id": "dep-unlisted"}, None],
        ids=["unpriced-group", "unknown-deployment", "no-header"],
    )
    async def test_without_a_priced_served_group_the_requested_price_applies(
        self, proxy: _ProxyChat, mission: Recorder, headers: dict[str, str] | None
    ) -> None:
        await proxy.call({"prompt_tokens": 20_000, "completion_tokens": 0, "total_tokens": 20_000}, headers=headers)

        assert mission.calls == [("llm_input_tokens", "chatbot_input", 5.0)]

    async def test_a_model_without_cache_prices_bills_its_cache_at_the_input_price(
        self, proxy: _ProxyChat, mission: Recorder
    ) -> None:
        usage = {
            "prompt_tokens": 1_000,
            "completion_tokens": 10,
            "total_tokens": 1_010,
            "prompt_tokens_details": {"cached_tokens": 300, "cache_creation_tokens": 200},
        }

        await proxy.call(usage, model="gpt-5-mini")

        assert mission.calls == [
            ("llm_input_tokens", "chatbot_input", _credit(500, "0.25")),
            ("llm_output_tokens", "chatbot_output", _credit(10, "2")),
            ("llm_cached_tokens", "chatbot_cached_input", _credit(300, "0.25")),
            ("llm_cache_creation_tokens", "chatbot_cache_creation_input", _credit(200, "0.25")),
        ]

    @pytest.mark.parametrize("stream", [False, True], ids=["completion", "stream"])
    async def test_an_answer_replayed_from_the_proxy_cache_is_free(
        self, proxy: _ProxyChat, mission: Recorder, stream: bool
    ) -> None:
        """The proxy's response cache replays the first call's usage without calling the provider."""
        await proxy.call(CLAUDE_TURN, headers={"x-litellm-cache-key": "litellm.cache:4f258be7"}, stream=stream)

        assert mission.calls == []

    @pytest.mark.parametrize(
        ("proxy_cost", "warned"), [(0.1005, False), (0.11, True)], ids=["half-percent", "ten-percent"]
    )
    @pytest.mark.parametrize("stream", [False, True], ids=["completion", "stream"])
    async def test_a_gap_above_one_percent_with_the_proxy_cost_is_logged(
        self,
        proxy: _ProxyChat,
        mission: Recorder,
        logged: list[logging.LogRecord],
        stream: bool,
        proxy_cost: float,
        warned: bool,
    ) -> None:
        """$0.10 computed (20,000 tokens at $5/M); the proxy states its price in a stream's usage, else in a header."""
        usage: dict[str, Any] = {"prompt_tokens": 20_000, "completion_tokens": 0, "total_tokens": 20_000}
        if stream:
            usage["cost"] = proxy_cost

        await proxy.call(usage, stream=stream, headers=None if stream else {"x-litellm-response-cost": str(proxy_cost)})

        assert mission.calls == [("llm_input_tokens", "chatbot_input", 5.0)], (
            "the computed price is still the one booked"
        )
        gaps = [r.getMessage() for r in logged if "differs from the proxy" in r.getMessage()]
        assert len(gaps) == int(warned)
        if warned:
            assert "model claude-opus-4-5" in gaps[0]
            assert f"against ${proxy_cost}" in gaps[0]

    async def test_nothing_is_booked_for_an_unpriced_model(self, proxy: _ProxyChat, mission: Recorder) -> None:
        await proxy.call({"prompt_tokens": 20_000, "completion_tokens": 0, "total_tokens": 20_000}, model="unpriced")

        assert mission.calls == []

    @pytest.mark.parametrize("mission_id", [None, "mission-unknown"], ids=["no-mission", "unregistered-mission"])
    async def test_a_call_no_registered_mission_claims_books_nothing(
        self, proxy: _ProxyChat, mission: Recorder, mission_id: str | None, logged: list[logging.LogRecord]
    ) -> None:
        await proxy.call(CLAUDE_TURN, mission_id=mission_id)

        assert mission.calls == []
        unbilled = [r.getMessage() for r in logged if "not billed" in r.getMessage()]
        assert len(unbilled) == (1 if mission_id else 0)
        assert all("mission mission-unknown has no cost service registered" in line for line in unbilled)


@pytest.mark.unit
@pytest.mark.usefixtures("catalogue")
class TestMissionRouting:
    """litellm puts the request ``metadata`` in ``litellm_params``; the other two containers are fallbacks."""

    @staticmethod
    def _response() -> ModelResponse:
        return ModelResponse(usage=Usage(prompt_tokens=20_000, completion_tokens=0, total_tokens=20_000))

    @pytest.mark.parametrize(
        ("kwargs", "billed"),
        [
            ({"litellm_params": {"metadata": {"dk_mission_id": "mission-1"}}}, "mission-1"),
            ({"metadata": {"dk_mission_id": "mission-1"}}, "mission-1"),
            ({"standard_logging_object": {"metadata": {"dk_mission_id": "mission-1"}}}, "mission-1"),
            (
                {
                    "litellm_params": {"metadata": {"dk_mission_id": "mission-2"}},
                    "standard_logging_object": {"metadata": {"dk_mission_id": "mission-1"}},
                },
                "mission-2",
            ),
            (
                {
                    "litellm_params": {"metadata": {"dk_mission_id": ""}},
                    "metadata": None,
                    "standard_logging_object": {"metadata": {"dk_mission_id": "mission-1"}},
                },
                "mission-1",
            ),
            ({"litellm_params": {"metadata": {"dk_mission_id": 2}}}, "2"),
            ({"litellm_params": None, "standard_logging_object": "not-a-dict"}, None),
            ({"litellm_params": {"metadata": {}}}, None),
        ],
        ids=[
            "litellm-params",
            "top-level",
            "standard-logging",
            "first-wins",
            "empty-skipped",
            "non-str-id",
            "malformed",
            "absent",
        ],
    )
    async def test_the_mission_is_read_from_the_first_container_naming_one(
        self, kwargs: dict[str, Any], billed: str | None
    ) -> None:
        costs = {"mission-1": Recorder(), "mission-2": Recorder(), "2": Recorder()}
        for mission_id, cost in costs.items():
            CostRegistry.register(mission_id, cost, 1)  # type: ignore[arg-type]
        try:
            await CostTrackingLogger().async_log_success_event(
                {"model": "claude-opus-4-5", **kwargs}, self._response(), None, None
            )
        finally:
            for mission_id, cost in costs.items():
                CostRegistry.unregister(mission_id, cost)  # type: ignore[arg-type]

        assert {m: c.calls for m, c in costs.items() if c.calls} == (
            {billed: [("llm_input_tokens", "chatbot_input", 5.0)]} if billed else {}
        )

    async def test_a_response_without_usage_books_nothing_and_says_so(
        self, mission: Recorder, logged: list[logging.LogRecord]
    ) -> None:
        await CostTrackingLogger().async_log_success_event(
            {"model": "claude-opus-4-5", "litellm_params": {"metadata": {"dk_mission_id": "mission-1"}}},
            None,
            None,
            None,
        )

        assert mission.calls == []
        (record,) = logged
        assert record.levelname == "WARNING", "the call was paid and is not billed"
        assert "model claude-opus-4-5 not billed" in record.getMessage()
        assert vars(record)["mission_id"] == "mission-1"


class _OldPromptDetails(BaseModel):
    """An older litellm ``PromptTokensDetailsWrapper`` without cache-creation."""

    cached_tokens: int | None = None


@pytest.mark.edge_case
class TestBook:
    @staticmethod
    async def _book(usage: Any) -> list[tuple[str, str, float]]:
        """Book on a spec parsed from a proxy row: Sonnet's prices, cache reads and writes priced apart."""
        spec = ModelParser(
            ProxyCatalogue.row("claude", cache_read_input_token_cost=3e-07, cache_creation_input_token_cost=3.75e-06)
        ).to_model_spec()
        cost = Recorder()
        await CostTrackingLogger._book(usage, spec, cost, Decimal(1), "mission-1")  # type: ignore[arg-type]
        return cost.calls

    @pytest.mark.parametrize(
        ("prompt_details", "completion_details", "expected"),
        [
            (
                _OldPromptDetails(cached_tokens=10),
                {"reasoning_tokens": 5},
                [
                    ("llm_input_tokens", 90),
                    ("llm_output_tokens", 35),
                    ("llm_reasoning_tokens", 5),
                    ("llm_cached_tokens", 10),
                ],
            ),
            (None, None, [("llm_input_tokens", 100), ("llm_output_tokens", 40)]),
            (
                {"cached_tokens": None, "cache_creation_tokens": 0},
                {},
                [("llm_input_tokens", 100), ("llm_output_tokens", 40)],
            ),
            (
                {"cached_tokens": 70, "cache_creation_tokens": 60},
                {"reasoning_tokens": 55},
                [("llm_reasoning_tokens", 55), ("llm_cached_tokens", 70), ("llm_cache_creation_tokens", 60)],
            ),
        ],
        ids=["old-wrapper", "no-details", "null-and-zero-details", "parts-exceed-totals"],
    )
    async def test_each_part_is_subtracted_from_its_total_and_never_goes_negative(
        self, prompt_details: Any, completion_details: Any, expected: list[tuple[str, int]]
    ) -> None:
        """Usage of 100 prompt and 40 completion tokens; a total smaller than its parts bills the parts only."""
        usage = Usage(prompt_tokens=100, completion_tokens=40, total_tokens=140)
        usage.prompt_tokens_details = prompt_details
        usage.completion_tokens_details = completion_details

        calls = await self._book(usage)

        prices = {
            "llm_input_tokens": "3",
            "llm_output_tokens": "15",
            "llm_reasoning_tokens": "15",
            "llm_cached_tokens": "0.3",
            "llm_cache_creation_tokens": "3.75",
        }
        assert [(name, amount) for name, _, amount in calls] == [
            (name, _credit(tokens, prices[name])) for name, tokens in expected
        ]


@pytest.mark.unit
class TestCredit:
    @pytest.mark.parametrize(
        ("tokens", "price", "multiplier", "expected"),
        [
            (20_000, Decimal(1), Decimal(1), 1.0),
            (1_000_000, Decimal(15), Decimal(1), 750.0),
            (1_234, Decimal("0.375"), Decimal("1.3"), 0.03007875),
            (7, Decimal("6.25"), Decimal("1.15"), 0.0025156250),
            (0, Decimal(25), Decimal(2), 0.0),
        ],
    )
    def test_tokens_times_the_price_per_million_at_0_02_eur_a_credit(
        self, tokens: int, price: Decimal, multiplier: Decimal, expected: float
    ) -> None:
        assert CostTrackingLogger.token_to_dk_credit(tokens, price, multiplier) == expected

    def test_the_multiplier_defaults_to_one(self) -> None:
        assert CostTrackingLogger.token_to_dk_credit(1_234, Decimal("0.375")) == 0.0231375  # ruff: ignore[float-equality-comparison] - exact Decimal arithmetic, converted to float once


@pytest.mark.lifecycle
class TestCostRegistry:
    @pytest.mark.parametrize(
        ("given", "kept"),
        [
            (0.5, Decimal("1.0")),
            (0.999, Decimal("1.0")),
            (1, Decimal(1)),
            (1.1, Decimal("1.1")),
            (Decimal("2.35"), Decimal("2.35")),
        ],
    )
    def test_the_multiplier_is_an_exact_decimal_never_below_one(self, given: Any, kept: Decimal) -> None:
        cost = Recorder()
        CostRegistry.register("m-mult", cost, given)  # type: ignore[arg-type]
        try:
            entry = CostRegistry.get("m-mult")
            assert entry is not None
            assert (entry[0], entry[1], str(entry[1])) == (cost, kept, str(kept))
        finally:
            CostRegistry.unregister("m-mult", cost)  # type: ignore[arg-type]
        assert CostRegistry.get("m-mult") is None

    @pytest.mark.concurrency
    @pytest.mark.usefixtures("catalogue")
    async def test_the_latest_running_turn_pays_and_the_first_to_end_leaves_the_other_billed(self) -> None:
        """Regression: the first turn to end unregistered the mission, so a concurrent turn went unbilled."""
        first, second, stranger = Recorder(), Recorder(), Recorder()
        call = (
            {"model": "claude-opus-4-5", "litellm_params": {"metadata": {"dk_mission_id": "m-both"}}},
            ModelResponse(usage=Usage(prompt_tokens=20_000, completion_tokens=0, total_tokens=20_000)),
            None,
            None,
        )
        CostRegistry.register("m-both", first, 1)  # type: ignore[arg-type]
        CostRegistry.register("m-both", second, 3)  # type: ignore[arg-type]
        CostRegistry.unregister("m-both", stranger)  # type: ignore[arg-type]
        CostRegistry.unregister("m-other", second)  # type: ignore[arg-type]
        await CostTrackingLogger().async_log_success_event(*call)

        CostRegistry.unregister("m-both", second)  # type: ignore[arg-type]
        await CostTrackingLogger().async_log_success_event(*call)

        CostRegistry.unregister("m-both", first)  # type: ignore[arg-type]
        await CostTrackingLogger().async_log_success_event(*call)

        assert (first.calls, second.calls) == (
            [("llm_input_tokens", "chatbot_input", 5.0)],
            [("llm_input_tokens", "chatbot_input", 15.0)],
        )
        assert CostRegistry.get("m-both") is None


@pytest.mark.idempotency
class TestRegister:
    @pytest.mark.parametrize("before", [None, [], ["langfuse"]], ids=["unset", "empty", "other-callback"])
    def test_one_logger_is_appended_whatever_was_there(self, monkeypatch: pytest.MonkeyPatch, before: Any) -> None:
        monkeypatch.setattr(litellm, "callbacks", before)

        CostTrackingLogger.register()
        CostTrackingLogger.register()

        assert [cb if isinstance(cb, str) else type(cb) for cb in litellm.callbacks] == [
            *(before or []),
            CostTrackingLogger,
        ]


@pytest.mark.unit
@pytest.mark.usefixtures("catalogue")
class TestRunUsage:
    def test_token_usage_keeps_litellm_totals_and_their_parts(self) -> None:
        usage = Usage(**CLAUDE_TURN)

        token_usage = CostTrackingLogger.token_usage(
            usage, "claude-sonnet-4-5", LiteLLMRegistry.shared().try_get("claude-sonnet-4-5")
        )

        assert token_usage.model_dump(by_alias=True, exclude_none=True) == {
            "provider": "Google",
            "model": "claude-sonnet-4-5",
            "inputTokens": 16_025,
            "outputTokens": 1_204,
            "totalTokens": 17_229,
            "reasoningTokens": 380,
            "cachedInputTokens": 600,
            "cacheWriteInputTokens": 15_421,
        }

    def test_zero_parts_and_an_unknown_model_are_left_out(self) -> None:
        usage = Usage(
            prompt_tokens=10,
            completion_tokens=0,
            total_tokens=10,
            prompt_tokens_details={"cached_tokens": 0, "cache_creation_tokens": 0},
            completion_tokens_details={"reasoning_tokens": 0},
        )

        token_usage = CostTrackingLogger.token_usage(usage, None, None)

        assert token_usage.model_dump(by_alias=True, exclude_none=True) == {
            "inputTokens": 10,
            "outputTokens": 0,
            "totalTokens": 10,
        }

    @pytest.mark.lifecycle
    async def test_a_call_counts_toward_its_tasks_open_run_under_the_served_model_even_unbilled(
        self, proxy: _ProxyChat
    ) -> None:
        run = AgUiRunState("t", "r", "task-usage")
        token = RequestContext.bind(task_id="task-usage", mission_id="mission-usage")
        try:
            await proxy.call(
                {"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14},
                mission_id="mission-usage",
                headers={"x-litellm-model-group": "claude-sonnet-4-5"},
            )
        finally:
            RequestContext.reset(token)

        assert [(u.provider, u.model, u.input_tokens, u.output_tokens) for u in run.close() or []] == [
            ("Google", "claude-sonnet-4-5", 10, 4)
        ]

    @pytest.mark.lifecycle
    def test_a_call_is_dated_by_its_start_not_by_its_report(self, caplog: pytest.LogCaptureFixture) -> None:
        """LiteLLM reports a call after it ends: one started before its run closed is the run's, reported late."""
        run = AgUiRunState("t", "r", "task-late")
        started_in_run = datetime.now(timezone.utc) - timedelta(seconds=5)
        run.close()
        usage = Usage(prompt_tokens=10, completion_tokens=4, total_tokens=14)
        token = RequestContext.bind(task_id="task-late")
        try:
            with caplog.at_level(logging.DEBUG, logger="digitalkin"):
                CostTrackingLogger.count_toward_run(usage, "claude-sonnet-4-5", None, started_in_run)
                CostTrackingLogger.count_toward_run(
                    usage, "claude-sonnet-4-5", None, datetime.now(timezone.utc) + timedelta(1)
                )
        finally:
            RequestContext.reset(token)

        late = {id(r): r.getMessage() for r in caplog.records if "after its AG-UI run closed" in r.getMessage()}
        assert len(late) == 1, "only the call started while the run was open is reported as its late usage"

    def test_a_call_outside_any_task_is_not_read(self, logged: list[logging.LogRecord]) -> None:
        """No task, no run to count toward: the usage is not even converted, so nothing can fail."""

        class _Unreadable:
            def __getattr__(self, name: str) -> None:
                msg = f"usage.{name} read outside a task"
                raise AssertionError(msg)

        token = RequestContext.bind()
        try:
            CostTrackingLogger.count_toward_run(_Unreadable(), "claude-sonnet-4-5", None, datetime.now(timezone.utc))
        finally:
            RequestContext.reset(token)

        assert [r.getMessage() for r in logged] == []

    async def test_a_usage_failure_still_bills_the_call(
        self, mission: Recorder, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def boom(*_: Any) -> None:
            msg = "odd count"
            raise ValueError(msg)

        monkeypatch.setattr(AgUiRunState, "record_usage", boom)
        token = RequestContext.bind(task_id="task-billed")
        try:
            await CostTrackingLogger().async_log_success_event(
                {"model": "claude-opus-4-5", "litellm_params": {"metadata": {"dk_mission_id": "mission-1"}}},
                ModelResponse(usage=Usage(prompt_tokens=20_000, completion_tokens=0, total_tokens=20_000)),
                datetime.now(timezone.utc),
                None,
            )
        finally:
            RequestContext.reset(token)

        assert mission.calls == [("llm_input_tokens", "chatbot_input", 5.0)]


@pytest.mark.edge_case
@pytest.mark.usefixtures("catalogue")
class TestNeverRaises:
    async def test_a_failing_cost_service_is_logged_and_the_next_category_is_not_attempted(
        self, logged: list[logging.LogRecord]
    ) -> None:
        attempts: list[str] = []

        class Refusing:
            async def add(self, name: str, category: str, amount: float) -> None:
                attempts.append(name)
                msg = "cost service down"
                raise RuntimeError(msg)

        cost = Refusing()
        CostRegistry.register("mission-1", cost, 1)  # type: ignore[arg-type]
        try:
            await CostTrackingLogger().async_log_success_event(
                {"model": "claude-opus-4-5", "litellm_params": {"metadata": {"dk_mission_id": "mission-1"}}},
                ModelResponse(usage=Usage(**CLAUDE_TURN)),
                None,
                None,
            )
        finally:
            CostRegistry.unregister("mission-1", cost)  # type: ignore[arg-type]

        assert attempts == ["llm_input_tokens"]
        (record,) = logged
        assert (record.levelname, record.exc_info is not None) == ("ERROR", True)
        assert record.getMessage().startswith("LLM cost of model claude-opus-4-5 not fully booked")


@pytest.mark.contract
class TestCostConfig:
    def test_every_token_category_is_declared_with_its_type_and_billed_at_1_3(self) -> None:
        assert {name: (c.cost_name, c.cost_type, c.unit, c.rate) for name, c in LLM_COST_CONFIG.items()} == {
            "chatbot_input": ("chatbot_input", "TOKEN_INPUT", "tokens", 1.3),
            "chatbot_cached_input": ("chatbot_cached_input", "TOKEN_INPUT", "tokens", 1.3),
            "chatbot_output": ("chatbot_output", "TOKEN_OUTPUT", "tokens", 1.3),
            "chatbot_reasoning": ("chatbot_reasoning", "TOKEN_OUTPUT", "tokens", 1.3),
            "chatbot_cache_creation_input": ("chatbot_cache_creation_input", "TOKEN_INPUT", "tokens", 1.3),
        }
