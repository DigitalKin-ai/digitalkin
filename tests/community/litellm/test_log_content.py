"""What the LiteLLM layer logs: every cost told once with its figures, no provider or catalogue text."""

import asyncio
import re
import logging
from collections.abc import Iterator
from typing import Any

import litellm
import pytest
from litellm.types.utils import EmbeddingResponse, ModelResponse, Usage

from digitalkin.community.litellm import CostRegistry, CostTrackingLogger, LiteLLMRegistry
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.services.cost.exceptions import CostServiceError
from tests.community.litellm.litellm_proxy_catalogue import ProxyCatalogue
from tests.written_log import WrittenLog

pytestmark = [pytest.mark.comp_community, pytest.mark.security]

SECRET = "ORNITHORYNQUE-47"


class Written(logging.Handler):
    """Every record of the SDK logger, formatted with its traceback."""

    def __init__(self) -> None:
        """Take every level, without the debug lines that show content on purpose."""
        super().__init__(level=logging.DEBUG)
        self.addFilter(WrittenLog.hides_content)
        self.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        self.lines: list[str] = []
        self.missions: list[str | None] = []

    def emit(self, record: logging.LogRecord) -> None:
        """Keep the formatted record and its mission id."""
        self.lines.append(self.format(record))
        self.missions.append(vars(record).get("mission_id"))

    def visible(self) -> list[str]:
        """The records above debug.

        Returns:
            The formatted records.
        """
        return [line for line in self.lines if not line.startswith("DEBUG")]


class Costs:
    """A cost service that refuses the category named, and takes the others."""

    def __init__(self, refused: str = "", error: BaseException | None = None) -> None:
        """Start with nothing booked."""
        self.refused = refused
        self.error = error or RuntimeError(SECRET)
        self.booked: list[str] = []

    async def add(self, name: str, category: str, amount: float) -> None:  # ruff: ignore[unused-method-argument]
        """Book a category, or refuse it."""
        if name == self.refused:
            raise self.error
        self.booked.append(name)


@pytest.fixture
def written() -> Iterator[Written]:
    """Capture the SDK logger at debug."""
    handler, sdk = Written(), logging.getLogger("digitalkin")
    level = sdk.level
    sdk.addHandler(handler)
    sdk.setLevel(logging.DEBUG)
    yield handler
    sdk.removeHandler(handler)
    sdk.setLevel(level)


class TestCostOutcomes:
    """One visible line per cost, with the model and the token numbers."""

    @pytest.fixture(autouse=True)
    async def _catalogue(self, monkeypatch: pytest.MonkeyPatch, written: Written) -> None:
        registry = ProxyCatalogue(monkeypatch, [ProxyCatalogue.row("opus"), ProxyCatalogue.row("sonnet")]).registry()
        await registry.initialize()
        LiteLLMRegistry._shared = registry
        written.lines.clear()
        written.missions.clear()

    @staticmethod
    async def _call(model: str, headers: dict[str, str] | None = None, cost: Costs | None = None) -> None:
        response = ModelResponse(
            usage=Usage(
                prompt_tokens=1_100,
                completion_tokens=70,
                total_tokens=1_170,
                prompt_tokens_details={"cached_tokens": 100},
                completion_tokens_details={"reasoning_tokens": 20},
            )
        )
        await TestCostOutcomes._answer(response, model, headers, cost)

    @staticmethod
    async def _answer(
        response: Any, model: str = "opus", headers: dict[str, str] | None = None, cost: Costs | None = None
    ) -> None:
        response._hidden_params = {"additional_headers": {f"llm_provider-{k}": v for k, v in (headers or {}).items()}}
        if cost is not None:
            CostRegistry.register("missions:m1", cost, 1)  # type: ignore[arg-type]
        try:
            await CostTrackingLogger().async_log_success_event(
                {"model": f"litellm_proxy/{model}", "metadata": {"dk_mission_id": "missions:m1"}}, response, None, None
            )
        finally:
            if cost is not None:
                CostRegistry.unregister("missions:m1", cost)  # type: ignore[arg-type]

    async def test_a_normal_cost(self, written: Written) -> None:
        await self._call("opus", cost=Costs())

        (line,) = written.visible()
        assert line.startswith("INFO ")
        assert "model opus" in line
        assert "1000 input, 50 output, 20 reasoning, 100 cache read tokens" in line

    async def test_the_line_of_a_cost_holds_what_matters(self, written: Written) -> None:
        """The amount without the zeros of the arithmetic; the multiplier and the deployment are at debug."""
        await self._call("opus", {"x-litellm-model-id": "9" * 64}, Costs())

        (line,) = written.visible()
        assert re.search(r": \$0\.\d*[1-9], 1000 input, 50 output, 20 reasoning, 100 cache read tokens$", line)
        assert "times" not in line
        assert "9" * 64 not in line

    async def test_a_fallback_names_both_models_in_the_line_of_the_cost(self, written: Written) -> None:
        await self._call("opus", {"x-litellm-model-group": "sonnet"}, Costs())

        (line,) = written.visible()
        assert line.startswith("INFO ")
        assert "sonnet" in line
        assert "opus" in line

    async def test_a_cost_at_the_price_of_another_model_is_a_warning(self, written: Written) -> None:
        """The model that answered has no known price: the requested one's is used."""
        await self._call("opus", {"x-litellm-model-group": "haiku-9"}, Costs())

        (line,) = written.visible()
        assert line.startswith("WARNING ")
        assert "estimated" in line
        assert "haiku-9" in line
        assert "opus" in line
        assert "1000 input" in line

    async def test_an_unpriced_model(self, written: Written) -> None:
        costs = Costs()

        await self._call("unknown-1", cost=costs)

        (line,) = written.visible()
        assert costs.booked == []
        assert line.startswith("WARNING ")
        assert "unknown-1" in line
        assert "1100 prompt and 70 completion tokens" in line

    async def test_a_mission_without_a_cost_service(self, written: Written) -> None:
        await self._call("opus")

        (line,) = written.visible()
        assert line.startswith("WARNING ")
        assert "missions:m1" in line
        assert "opus" in line
        assert "1100 prompt and 70 completion tokens" in line

    async def test_a_refused_category_tells_what_is_lost_after_it(self, written: Written) -> None:
        costs = Costs(refused="llm_output_tokens")

        await self._call("opus", cost=costs)

        (line,) = written.visible()
        assert costs.booked == ["llm_input_tokens"]
        assert line.startswith("ERROR ")
        assert "opus" in line
        assert "1000 input, 50 output, 20 reasoning, 100 cache read tokens" in line
        assert "category llm_output_tokens" in line
        assert "RuntimeError" in line
        assert "Traceback" in line
        assert SECRET not in line

    async def test_a_refusal_the_cost_service_told_has_no_second_traceback(self, written: Written) -> None:
        await self._call("opus", cost=Costs("llm_output_tokens", CostServiceError(SECRET)))

        (line,) = written.visible()
        assert line.startswith("ERROR ")
        assert "category llm_output_tokens" in line
        assert "CostServiceError" in line
        assert "Traceback" not in line
        assert SECRET not in line

    async def test_an_interrupted_booking_is_told_and_still_cancelled(self, written: Written) -> None:
        """LiteLLM cancels a success callback that lasts more than 20 s."""
        costs = Costs("llm_output_tokens", asyncio.CancelledError())

        with pytest.raises(asyncio.CancelledError):
            await self._call("opus", cost=costs)

        (line,) = written.visible()
        assert costs.booked == ["llm_input_tokens"]
        assert line.startswith("ERROR ")
        assert "opus" in line
        assert "interrupted" in line
        assert "category llm_output_tokens" in line
        assert "may not be booked" in line
        assert "1000 input, 50 output, 20 reasoning, 100 cache read tokens" in line
        assert written.missions == ["missions:m1"]

    @pytest.mark.parametrize("price", ["free", "nan", "inf", "1e9999999"])
    async def test_a_proxy_price_that_is_not_a_number_is_unknown(self, written: Written, price: str) -> None:
        costs = Costs()

        await self._call("opus", {"x-litellm-response-cost": price}, costs)

        (line,) = written.visible()
        assert len(costs.booked) == 4
        assert line.startswith("INFO ")
        assert "handed to the cost service" in line

    async def test_an_unexpected_error_names_the_mission(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def broken(*_: Any) -> None:
            raise ValueError(SECRET)

        monkeypatch.setattr(LiteLLMRegistry, "served_route", broken)

        await self._call("opus", cost=Costs())

        (line,) = written.visible()
        assert line.startswith("ERROR ")
        assert SECRET not in line
        assert written.missions == ["missions:m1"]

    @pytest.mark.parametrize(("stated", "said"), [("9.5", "$9.5"), (None, "unknown"), ("free", "unknown")])
    async def test_an_estimate_has_the_price_of_the_proxy(
        self, written: Written, stated: str | None, said: str
    ) -> None:
        """The estimate is where a gap with the proxy is the most likely."""
        headers = {"x-litellm-model-group": "haiku-9"} | ({"x-litellm-response-cost": stated} if stated else {})

        await self._call("opus", headers, Costs())

        (line,) = written.visible()
        assert "estimated" in line
        assert f"the proxy's price is {said}" in line

    async def test_a_gap_names_the_model_requested_and_the_one_that_answered(self, written: Written) -> None:
        await self._call("opus", {"x-litellm-model-group": "sonnet", "x-litellm-response-cost": "9.5"}, Costs())

        (line,) = written.visible()
        assert "differs" in line
        assert "model sonnet (requested opus)" in line

    @pytest.mark.parametrize(
        "response",
        [
            ModelResponse(),
            ModelResponse(usage=Usage(prompt_tokens=0, completion_tokens=0, total_tokens=0)),
            EmbeddingResponse(),
        ],
        ids=["no-usage", "filled-by-litellm", "embedding"],
    )
    async def test_an_answer_without_usage_is_not_said_billed(self, written: Written, response: Any) -> None:
        """LiteLLM replaces the usage a provider did not send by zeros."""
        costs = Costs()

        await self._answer(response, cost=costs)

        (line,) = written.visible()
        assert costs.booked == []
        assert line.startswith("WARNING ")
        assert "opus not billed: its answer carries no token usage" in line
        assert written.missions[-1] == "missions:m1"

    async def test_the_price_of_the_proxy_is_told_when_the_usage_is_missing(self, written: Written) -> None:
        await self._answer(ModelResponse(usage=Usage()), headers={"x-litellm-response-cost": "0.02"}, cost=Costs())

        (line,) = written.visible()
        assert "carries no token usage" in line
        assert "the proxy's price is $0.02" in line

    async def test_a_replay_without_usage_is_a_replay(self, written: Written) -> None:
        await self._answer(ModelResponse(usage=Usage()), headers={"x-litellm-cache-key": "k1"}, cost=Costs())

        assert written.visible() == []
        assert [line for line in written.lines if "replayed a cached answer" in line]

    @pytest.mark.parametrize(
        ("usage", "booked"),
        [
            (Usage(prompt_tokens=9, completion_tokens=0, total_tokens=9), ["llm_input_tokens"]),
            (
                Usage(
                    prompt_tokens=0, completion_tokens=0, total_tokens=0, prompt_tokens_details={"cached_tokens": 5}
                ),
                ["llm_cached_tokens"],
            ),
        ],
        ids=["prompt-only", "details-only"],
    )
    async def test_a_usage_with_any_token_is_booked(self, written: Written, usage: Usage, booked: list[str]) -> None:
        costs = Costs()

        await self._answer(EmbeddingResponse(usage=usage), cost=costs)

        (line,) = written.visible()
        assert costs.booked == booked
        assert "handed to the cost service" in line

    async def test_a_free_model_keeps_its_line(self, written: Written, monkeypatch: pytest.MonkeyPatch) -> None:
        rows = [ProxyCatalogue.row("free", input_cost_per_token=0, output_cost_per_token=0)]
        LiteLLMRegistry._shared = ProxyCatalogue(monkeypatch, rows).registry()
        await LiteLLMRegistry._shared.initialize()
        written.lines.clear()

        await self._call("free", cost=Costs())

        (line,) = written.visible()
        assert line.startswith("INFO ")
        assert "1000 input" in line

    async def test_a_gap_with_the_proxy_price_has_the_figures(self, written: Written) -> None:
        await self._call("opus", {"x-litellm-response-cost": "9.5"}, Costs())

        (line,) = written.visible()
        assert line.startswith("WARNING ")
        assert "$9.5" in line
        assert "1000 input" in line

    async def test_a_replayed_answer_is_not_a_warning(self, written: Written) -> None:
        await self._call("opus", {"x-litellm-cache-key": "k1"}, Costs())

        assert written.visible() == []
        assert [line for line in written.lines if "opus" in line and "not billed" in line]

    async def test_a_usage_that_cannot_be_counted_is_told_without_its_text(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def broken(*_: Any) -> None:
            raise ValueError(SECRET)

        monkeypatch.setattr(AgUiRunState, "record_usage", broken)
        token = RequestContext.bind(task_id="tasks:t1")
        try:
            await self._call("opus", cost=Costs())
        finally:
            RequestContext.reset(token)

        assert [line.split(" ", 1)[0] for line in written.visible()] == ["ERROR", "INFO"]
        assert "opus" in written.visible()[0]
        assert [line for line in written.lines if SECRET in line] == []


class TestCatalogue:
    """The proxy's catalogue."""

    async def test_an_entry_that_does_not_parse_is_told_by_its_model(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rows = [ProxyCatalogue.row("good"), ProxyCatalogue.row(None)]
        registry = ProxyCatalogue(monkeypatch, rows).registry()

        await registry.initialize()

        (line,) = written.visible()
        assert line.startswith("WARNING ")
        assert "TypeError" in line
        assert len(registry) == 1

    async def test_a_price_that_is_ignored_names_its_model_and_field(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rows = [ProxyCatalogue.row("odd", cache_read_input_token_cost="free", cache_creation_input_token_cost=-1)]

        await ProxyCatalogue(monkeypatch, rows).registry().initialize()

        assert len(written.visible()) == 2
        assert all("odd" in line for line in written.visible())
        assert "cache_read_input_token_cost" in written.visible()[0]
        assert "cache_creation_input_token_cost" in written.visible()[1]

    async def test_a_load_is_one_debug_line(self, written: Written, monkeypatch: pytest.MonkeyPatch) -> None:
        await ProxyCatalogue(monkeypatch, [ProxyCatalogue.row("a")]).registry().initialize_many(["a"])

        assert len(written.lines) == 1
        assert written.lines[0].startswith("DEBUG ")


class TestLibrary:
    """What LiteLLM prints by itself."""

    async def test_a_failed_call_prints_no_banner(self, capsys: pytest.CaptureFixture[str]) -> None:
        """LiteLLM prints "Give Feedback / Get Help" on stdout, outside any logger, unless told not to."""
        with pytest.raises(litellm.exceptions.InternalServerError):
            await litellm.acompletion(
                model="openai/gpt-5-mini",
                messages=[{"role": "user", "content": "hi"}],
                api_key="sk-test",
                api_base="http://127.0.0.1:9",
                num_retries=0,
                max_retries=0,
            )

        assert "Give Feedback" not in capsys.readouterr().out
