"""Compaction policy: the settings, the summary model, and the compactor a head model gets.

The summary model is loaded by the real ``LiteLLMRegistry`` from a ``/model/info`` answer, and the
summarizer is the real ``SafeLiteLLM.from_spec`` model: the policy is read off what is built.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

from agno.agent import Agent
from agno.team import Team
from pydantic import ValidationError

from digitalkin.community.agno.compaction import ContextSize, HistoryCompactor, get_compaction_settings
from digitalkin.community.agno.db import AGNO_STORAGE_CONFIG, StorageDb
from digitalkin.community.agno.safe_litellm import SafeLiteLLM
from digitalkin.community.litellm import LiteLLMRegistry, ModelParser, ModelSpec
from digitalkin.community.litellm.settings import get_litellm_settings
from tests.community.agno.agno_llm_storage_backend import StorageBackend
from tests.community.litellm.litellm_proxy_catalogue import ProxyCatalogue

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

pytestmark = [pytest.mark.comp_community]

_VARS = ("ENABLED", "MAX_TOKENS", "WINDOW_RATIO", "UNCOMPACTED_RUNS", "SUMMARY_MODEL")


@pytest.fixture(autouse=True)
async def _released_storage_clients() -> AsyncIterator[None]:
    """Release the storage clients each compactor's db holds, so no breaker outlives the test."""
    yield
    await StorageBackend.close_all()


@pytest.fixture(autouse=True)
def _clean_settings(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    for name in _VARS:
        monkeypatch.delenv(f"DIGITALKIN_COMPACTION_{name}", raising=False)
    monkeypatch.setenv("LITELLM_BASE_URL", "http://proxy.test")
    monkeypatch.setenv("LITELLM_API_KEY", "sk-test")
    monkeypatch.delenv("LITELLM_PROMPT_CACHE_TTL", raising=False)
    monkeypatch.setattr(LiteLLMRegistry, "_shared", None)
    get_litellm_settings.cache_clear()
    get_compaction_settings.cache_clear()
    yield
    get_litellm_settings.cache_clear()
    get_compaction_settings.cache_clear()


def _set(monkeypatch: pytest.MonkeyPatch, name: str, value: str) -> None:
    monkeypatch.setenv(f"DIGITALKIN_COMPACTION_{name}", value)
    get_compaction_settings.cache_clear()


@pytest.mark.validation
class TestSettings:
    def test_defaults(self) -> None:
        settings = get_compaction_settings()
        assert (settings.enabled, settings.window_ratio, settings.uncompacted_runs, settings.summary_model) == (
            True,
            0.9,
            5,
            "claude-haiku-5.5",
        )
        assert get_compaction_settings() is settings, "read once per process"

    def test_reads_the_prefixed_names(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("WINDOW_RATIO", "0.1")  # an unprefixed name is not a compaction setting
        _set(monkeypatch, "ENABLED", "false")
        _set(monkeypatch, "WINDOW_RATIO", "0.5")
        _set(monkeypatch, "UNCOMPACTED_RUNS", "0")
        _set(monkeypatch, "SUMMARY_MODEL", "gpt-5.4-nano")
        settings = get_compaction_settings()
        assert (settings.enabled, settings.window_ratio, settings.uncompacted_runs, settings.summary_model) == (
            False,
            0.5,
            0,
            "gpt-5.4-nano",
        )

    @pytest.mark.parametrize(
        ("name", "value"),
        [("WINDOW_RATIO", "0"), ("WINDOW_RATIO", "1.01"), ("WINDOW_RATIO", "-0.5"), ("UNCOMPACTED_RUNS", "-1")],
    )
    def test_a_value_out_of_range_is_refused(self, monkeypatch: pytest.MonkeyPatch, name: str, value: str) -> None:
        _set(monkeypatch, name, value)
        with pytest.raises(ValidationError):
            get_compaction_settings()

    def test_the_whole_window_is_an_accepted_share(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _set(monkeypatch, "WINDOW_RATIO", "1")
        assert get_compaction_settings().window_ratio == 1.0  # ruff: ignore[float-equality-comparison] - passed through, never computed


@pytest.mark.wire
class TestLoadSummaryModel:
    """The summary model is whatever ``/model/info`` says the proxy serves under the configured name."""

    async def test_defaults_to_haiku_5_5_and_loads_only_that_model(self, monkeypatch: pytest.MonkeyPatch) -> None:
        catalogue = ProxyCatalogue(
            monkeypatch,
            [
                ProxyCatalogue.row("gpt-5", model="openai/gpt-5", max_input_tokens=400_000),
                ProxyCatalogue.row("claude-haiku-5.5", max_input_tokens=200_000, max_output_tokens=64_000),
            ],
        )
        spec = await HistoryCompactor.load_summary_model()
        assert isinstance(spec, ModelSpec)
        assert (spec.name, spec.capacity.context_window, spec.capacity.input_budget) == (
            "claude-haiku-5.5",
            200_000,
            136_000,
        )
        assert LiteLLMRegistry.shared().try_get("gpt-5") is None
        assert await HistoryCompactor.load_summary_model() is spec
        assert len(catalogue.requests) == 1, "a loaded model is not fetched again"

    async def test_environment_picks_another_model(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _set(monkeypatch, "SUMMARY_MODEL", "gpt-5.4-nano")
        ProxyCatalogue(monkeypatch, [ProxyCatalogue.row("claude-haiku-5.5"), ProxyCatalogue.row("gpt-5.4-nano")])
        spec = await HistoryCompactor.load_summary_model()
        assert spec is not None
        assert spec.name == "gpt-5.4-nano"

    @pytest.mark.parametrize(
        "answer",
        [
            {"rows": [ProxyCatalogue.row("gpt-5")]},  # the proxy stopped serving the summary model
            {"rows": [ProxyCatalogue.row("claude-haiku-5.5")], "status": 503},  # the proxy is down
            {"rows": [{"model_name": "claude-haiku-5.5", "model_info": {}}]},  # served without prices
        ],
        ids=["not-served", "proxy-down", "no-prices"],
    )
    async def test_a_summary_model_that_cannot_be_loaded_falls_back_to_the_agents(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        answer: dict[str, Any],
    ) -> None:
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        catalogue = ProxyCatalogue(monkeypatch, **answer)
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            assert await HistoryCompactor.load_summary_model() is None
        assert len(catalogue.requests) == 1
        assert any("Summary model claude-haiku-5.5 could not be loaded" in r.getMessage() for r in caplog.records)

    async def test_empty_name_uses_the_agents_model_without_asking_the_proxy(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _set(monkeypatch, "SUMMARY_MODEL", "")
        catalogue = ProxyCatalogue(monkeypatch, [ProxyCatalogue.row("claude-haiku-5.5")])
        assert await HistoryCompactor.load_summary_model() is None
        assert catalogue.requests == []

    async def test_loaded_with_compaction_off_too(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """An archetype may still have it write Agno's session summary."""
        _set(monkeypatch, "ENABLED", "false")
        ProxyCatalogue(monkeypatch, [ProxyCatalogue.row("claude-haiku-5.5")])
        spec = await HistoryCompactor.load_summary_model()
        assert spec is not None
        assert spec.name == "claude-haiku-5.5"


@pytest.mark.unit
class TestForModel:
    @staticmethod
    def _spec(name: str = "claude-sonnet-5", context_window: int = 1_000_000, max_output: int = 0) -> ModelSpec:
        row = ProxyCatalogue.row(name, max_input_tokens=context_window, max_output_tokens=max_output)
        return ModelParser(row).to_model_spec()

    @staticmethod
    def _compactor(
        model: ModelSpec,
        summary: ModelSpec | None = None,
        headers: dict[str, str] | None = None,
        context_size: ContextSize | None = None,
        cancel_event: asyncio.Event | None = None,
    ) -> HistoryCompactor | None:
        return HistoryCompactor.for_model(
            model,
            summary_spec=summary,
            db=StorageDb(storage=StorageBackend().client(dict(AGNO_STORAGE_CONFIG))),
            session_id="s1",
            mission_id="mission-1",
            extra_headers=headers if headers is not None else {},
            cancel_event=cancel_event,
            context_size=context_size,
        )

    async def test_disabled_compaction_builds_nothing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _set(monkeypatch, "ENABLED", "false")
        assert self._compactor(self._spec(), self._spec("claude-haiku-5.5")) is None

    async def test_summaries_are_written_by_the_summary_model(self) -> None:
        compactor = self._compactor(self._spec(), self._spec("claude-haiku-5.5", context_window=200_000))
        assert compactor is not None
        summarizer = compactor.compaction.model
        assert isinstance(summarizer, SafeLiteLLM)
        assert (summarizer.id, compactor.model_id) == ("claude-haiku-5.5", "claude-sonnet-5")
        assert compactor.compaction.compact_at_tokens == 900_000, "the threshold still follows the agent's model"
        assert compactor.compaction.summarize_char_budget == 400_000, "the read follows the summarizer's window"

    async def test_without_a_summary_model_the_agents_model_writes_them(self) -> None:
        compactor = self._compactor(self._spec("gpt-5", context_window=400_000))
        assert compactor is not None
        assert compactor.compaction.model.id == "gpt-5"  # type: ignore[union-attr]
        assert compactor.compaction.summarize_char_budget == 800_000

    async def test_the_summarizer_is_billed_traced_and_stopped_with_the_run(self) -> None:
        headers = {"langfuse_session_id": "s1"}
        stop = asyncio.Event()
        compactor = self._compactor(self._spec(), self._spec("claude-haiku-5.5"), headers=headers, cancel_event=stop)
        assert compactor is not None
        summarizer = compactor.compaction.model
        assert isinstance(summarizer, SafeLiteLLM)
        assert summarizer.compactor is None, "a summary request is never itself compacted"
        assert summarizer.request_params == {
            "drop_params": True,
            "num_retries": 0,
            "metadata": {"dk_mission_id": "mission-1"},  # the summary is billed to the mission
        }
        assert summarizer.extra_headers == {"langfuse_session_id": "s1", "x-litellm-session-id": "s1"}
        assert headers == {"langfuse_session_id": "s1"}, "the head model's headers are not written to"
        assert summarizer.cancel_event is stop
        assert summarizer.temperature == 0.2  # ruff: ignore[float-equality-comparison] - passed through, never computed
        assert (summarizer.api_base, summarizer.api_key) == ("http://proxy.test", "sk-test")

    async def test_a_claude_summarizer_writes_no_prompt_cache(self) -> None:
        """A single summary call never reads its cache back, and writing costs more than plain input (DEV-977)."""
        compactor = self._compactor(self._spec("claude-sonnet-4-5"), self._spec("claude-haiku-4.5"))
        assert compactor is not None
        summarizer = compactor.compaction.model
        assert isinstance(summarizer, SafeLiteLLM)
        assert summarizer.enable_prompt_caching is False
        head = SafeLiteLLM.from_spec(self._spec("claude-haiku-4.5"))
        assert head.enable_prompt_caching is True, "the same model as a head does cache"

    async def test_policy_comes_from_the_environment(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _set(monkeypatch, "WINDOW_RATIO", "0.5")
        _set(monkeypatch, "UNCOMPACTED_RUNS", "2")
        compactor = self._compactor(self._spec())
        assert compactor is not None
        assert (compactor.threshold_tokens, compactor.compaction.compact_at_tokens) == (500_000, 500_000)
        assert compactor.compaction.uncompacted_runs == 2
        assert compactor.compaction.store_compacted_messages is False

    @pytest.mark.parametrize(
        ("context_size", "threshold"),
        [(ContextSize.LARGE, 900_000), (ContextSize.MEDIUM, 700_000), (ContextSize.SMALL, 500_000), (None, 300_000)],
    )
    async def test_the_setup_size_overrides_the_environment(
        self, monkeypatch: pytest.MonkeyPatch, context_size: ContextSize | None, threshold: int
    ) -> None:
        _set(monkeypatch, "WINDOW_RATIO", "0.3")
        compactor = self._compactor(self._spec(), context_size=context_size)
        assert compactor is not None
        assert compactor.threshold_tokens == threshold

    @pytest.mark.parametrize(
        ("context_window", "max_output", "threshold"),
        [
            (200_000, 64_000, 122_400),  # input plus max_tokens must fit the window: the output is reserved
            (200_000, 200_000, 180_000),  # Gemini as the proxy reports it: a separate output budget
            (200_000, 300_000, 180_000),
            (200_000, 0, 180_000),
            (0, 0, 200_000),  # a model the proxy reports no window for
        ],
    )
    async def test_the_threshold_leaves_the_output_its_room(
        self, context_window: int, max_output: int, threshold: int
    ) -> None:
        compactor = self._compactor(self._spec(context_window=context_window, max_output=max_output))
        assert compactor is not None
        assert compactor.threshold_tokens == threshold


@pytest.mark.unit
class TestHistoryKwargs:
    def test_compaction_owns_the_replay_window(self) -> None:
        assert HistoryCompactor.history_kwargs() == {
            "num_history_messages": None,
            "num_history_runs": 10_000,
            "max_tool_calls_from_history": None,
            "enable_session_summaries": False,  # no second summary of the same history
            "add_session_summary_to_context": False,
        }

    @pytest.mark.parametrize("component", [Agent, Team])
    def test_agno_takes_every_setting(self, component: Any) -> None:
        kwargs = HistoryCompactor.history_kwargs()
        built = component(members=[], **kwargs) if component is Team else component(**kwargs)
        assert {
            "num_history_messages": built.num_history_messages,
            "num_history_runs": built.num_history_runs,
            "max_tool_calls_from_history": built.max_tool_calls_from_history,
            "enable_session_summaries": built.enable_session_summaries,
            "add_session_summary_to_context": built.add_session_summary_to_context,
        } == kwargs
