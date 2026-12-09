"""SafeLiteLLM.from_spec must not send parameters the target model rejects, and wires proxy and costs.

The spec is the one ``ModelParser`` builds from a ``/model/info`` row, so the budget and the output
cap are the ones the registry would hand over, not numbers written next to the assertion.
"""

import asyncio
from collections.abc import Iterator

import litellm
import pytest

from digitalkin.community.agno.safe_litellm import SafeLiteLLM
from digitalkin.community.litellm import (
    CostTrackingLogger,
    LiteLLMConfig,
    LiteLLMRegistry,
    ModelParser,
    ModelSpec,
    get_litellm_settings,
)
from tests.community.litellm.litellm_proxy_catalogue import ProxyCatalogue

pytestmark = [pytest.mark.comp_community]


@pytest.fixture(autouse=True)
def registry(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(litellm, "callbacks", [])
    monkeypatch.setattr(litellm, "use_litellm_proxy", False)
    monkeypatch.delenv("LITELLM_PROMPT_CACHE_TTL", raising=False)
    monkeypatch.setattr(
        LiteLLMRegistry,
        "_shared",
        LiteLLMRegistry(LiteLLMConfig(base_url="http://proxy", bearer_token="token")),  # ruff: ignore[hardcoded-password-func-arg] - a test token
    )
    get_litellm_settings.cache_clear()
    yield
    get_litellm_settings.cache_clear()


def _spec(name: str, context_window: int = 128_000, max_output: int = 4096) -> ModelSpec:
    row = ProxyCatalogue.row(name, max_input_tokens=context_window, max_output_tokens=max_output)
    return ModelParser(row).to_model_spec()


@pytest.mark.unit
class TestTemperature:
    @pytest.mark.parametrize("name", ["claude-sonnet-5", "claude-haiku-5.5", "claude-opus-5", "claude-fable-5"])
    def test_a_claude_5_model_is_not_sent_a_temperature(self, name: str) -> None:
        model = SafeLiteLLM.from_spec(_spec(name), temperature=0.2)

        assert model.send_temperature is False
        assert "temperature" not in model.get_request_params()
        assert model.temperature == 0.2, "the value is kept on the model, only the request leaves it out"  # ruff: ignore[float-equality-comparison] - passed through, never computed

    @pytest.mark.parametrize("name", ["gpt-5", "claude-haiku-4.5", "claude-sonnet-4-5", "gemini-2.5-pro"])
    def test_other_models_send_temperature(self, name: str) -> None:
        model = SafeLiteLLM.from_spec(_spec(name), temperature=0.2)

        assert model.send_temperature is True
        assert model.get_request_params()["temperature"] == 0.2  # ruff: ignore[float-equality-comparison] - passed through, never computed

    def test_default_temperature(self) -> None:
        assert SafeLiteLLM.from_spec(_spec("gpt-5")).get_request_params()["temperature"] == 0.7  # ruff: ignore[float-equality-comparison] - passed through, never computed

    def test_a_zero_temperature_is_a_value_not_a_default(self) -> None:
        assert SafeLiteLLM.from_spec(_spec("gpt-5"), temperature=0.0).temperature == 0.0  # ruff: ignore[float-equality-comparison] - passed through, never computed


@pytest.mark.unit
class TestPromptCaching:
    def test_claude_models_enable_caching(self) -> None:
        model = SafeLiteLLM.from_spec(_spec("claude-sonnet-5"))

        assert model.enable_prompt_caching is True
        assert model.cache_control == {"type": "ephemeral"}

    @pytest.mark.regression
    def test_a_caller_can_turn_it_off(self) -> None:
        """A one-shot call (the compaction summary) wrote 960 955 tokens to the cache, never read (DEV-977)."""
        assert SafeLiteLLM.from_spec(_spec("claude-haiku-5.5"), prompt_caching=False).enable_prompt_caching is False

    @pytest.mark.parametrize("name", ["gpt-5", "gemini-2.5-pro", "anthropic-claude", "my-claude-sonnet-5"])
    def test_non_anthropic_models_do_not(self, name: str) -> None:
        assert SafeLiteLLM.from_spec(_spec(name)).enable_prompt_caching is False

    def test_the_ttl_of_the_environment_is_written_on_every_marker(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("LITELLM_PROMPT_CACHE_TTL", "1h")
        get_litellm_settings.cache_clear()
        model = SafeLiteLLM.from_spec(_spec("claude-sonnet-5"))
        tools = [{"type": "function", "function": {"name": "a", "parameters": {"type": "object", "properties": {}}}}]

        assert model.cache_control == {"type": "ephemeral", "ttl": "1h"}
        assert model.get_request_params(tools=tools)["tools"][-1]["cache_control"] == {"type": "ephemeral", "ttl": "1h"}


@pytest.mark.edge_case
class TestSummarizedThinking:
    @pytest.mark.parametrize("name", ["claude-opus-5", "claude-opus-5-thinking", "claude-opus-5.1", "claude-fable-5"])
    def test_opus_and_fable_5_request_summarized_thinking(self, name: str) -> None:
        params = SafeLiteLLM.from_spec(_spec(name), temperature=0.2).get_request_params()

        assert params["thinking"] == {"type": "adaptive", "display": "summarized"}
        assert "temperature" not in params

    @pytest.mark.parametrize(
        "name", ["claude-sonnet-5", "claude-haiku-4.5", "claude-opus-50", "claude-opus-4-5", "gpt-5", "opus-5"]
    )
    def test_other_models_leave_thinking_alone(self, name: str) -> None:
        assert "thinking" not in SafeLiteLLM.from_spec(_spec(name)).get_request_params()


@pytest.mark.unit
class TestWiring:
    def test_routes_through_the_shared_proxy(self) -> None:
        event = asyncio.Event()
        compactor = object()
        headers = {"langfuse_session_id": "m"}

        model = SafeLiteLLM.from_spec(
            _spec("gpt-5"),
            extra_headers=headers,
            session_id="session-1",
            mission_id="mission-1",
            cancel_event=event,
            compactor=compactor,  # type: ignore[arg-type]
        )

        assert litellm.use_litellm_proxy is True
        assert (model.id, model.api_base, model.api_key, model.max_tokens) == ("gpt-5", "http://proxy", "token", 4096)
        assert model.top_p is None
        assert model.extra_headers == {"langfuse_session_id": "m", "x-litellm-session-id": "session-1"}, (
            "the proxy's session affinity reads the header, not the body field"
        )
        assert headers == {"langfuse_session_id": "m"}, "the caller's headers are copied, not written to"
        assert model.extra_body == {"litellm_session_id": "session-1"}
        assert model.request_params == {
            "drop_params": True,
            "num_retries": 0,
            "metadata": {CostTrackingLogger.MISSION_METADATA_KEY: "mission-1"},
        }
        assert model.cancel_event is event
        assert model.compactor is compactor

    def test_the_request_carries_the_mission_and_never_litellms_own_retries(self) -> None:
        params = SafeLiteLLM.from_spec(_spec("claude-opus-5"), mission_id="mission-1").get_request_params()

        assert params["metadata"] == {"dk_mission_id": "mission-1"}
        assert params["num_retries"] == 0, "litellm resent a 504 twice: the model decides what is resent"
        assert params["drop_params"] is True
        assert params["thinking"] == {"type": "adaptive", "display": "summarized"}
        assert params["max_tokens"] == 4096

    @pytest.mark.parametrize("empty", [None, ""])
    def test_without_ids_no_metadata_nor_session(self, empty: str | None) -> None:
        model = SafeLiteLLM.from_spec(_spec("gpt-5"), session_id=empty, mission_id=empty)

        assert model.extra_headers == {}
        assert model.extra_body is None
        assert model.request_params == {"drop_params": True, "num_retries": 0}

    @pytest.mark.idempotency
    def test_cost_tracking_is_registered_once(self) -> None:
        SafeLiteLLM.from_spec(_spec("gpt-5"))
        SafeLiteLLM.from_spec(_spec("claude-sonnet-5"))

        assert sum(isinstance(cb, CostTrackingLogger) for cb in litellm.callbacks) == 1


@pytest.mark.edge_case
class TestInputBudget:
    def test_reserves_the_output_in_the_window(self) -> None:
        """The provider counts max_tokens against the same window as the input."""
        model = SafeLiteLLM.from_spec(_spec("claude-sonnet-5", 200_000, 64_000))

        assert (model.input_tokens, model.max_tokens) == (136_000, 64_000)

    @pytest.mark.parametrize("max_output", [1_048_576, 2_000_000])
    def test_an_output_as_large_as_the_window_is_a_separate_budget(self, max_output: int) -> None:
        """Gemini as the proxy reports it: max_output equals the window, so nothing is reserved."""
        model = SafeLiteLLM.from_spec(_spec("gemini-4-argon", 1_048_576, max_output))

        assert model.input_tokens == 1_048_576

    def test_unknown_window_leaves_no_budget(self) -> None:
        model = SafeLiteLLM.from_spec(_spec("gpt-5", 0))

        assert model.input_tokens is None, "0 would trim every request to nothing"
