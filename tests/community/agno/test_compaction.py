"""HistoryCompactor: token-threshold history compaction at the model layer.

The compaction record is stored through a real ``StorageDb`` over a real ``GrpcStorage`` talking
protobuf to an in-memory storage service, so samples and anchors come back through a ``Struct``.
Only the summarizer model, an LLM call, is scripted.
"""

from __future__ import annotations

import asyncio
import logging
import statistics
from collections.abc import AsyncIterator  # ruff: ignore[typing-only-standard-library-import]
from types import SimpleNamespace
from typing import Any

import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

from agno.compaction.compaction import DEFAULT_SUMMARIZE_CHAR_BUDGET
from agno.compaction.prompts import DEFAULT_COMPACTION_PROMPT, LENGTH_RULE_COMPACT, SUMMARY_PREFIX
from agno.metrics import MessageMetrics, RunMetrics
from agno.models.message import Message
from agno.run.agent import CompactionCompletedEvent, CompactionStartedEvent, RunOutput
from agno.utils.tokens import count_tokens
from hypothesis import given, settings
from hypothesis import strategies as st

from digitalkin.community.agno.agno_adapter import AgnoStreamAdapter
from digitalkin.community.agno.compaction import ContextSize, DkCompaction, HistoryCompactor, TokenCalibration
from digitalkin.community.agno.db import AGNO_STORAGE_CONFIG, StorageDb
from digitalkin.services.storage.default_storage import DefaultStorage
from tests.community.agno.agno_llm_storage_backend import StorageBackend

pytestmark = [pytest.mark.comp_community]


@pytest.fixture(autouse=True)
async def _released_storage_clients() -> AsyncIterator[None]:
    """Release the storage clients each ``_Store`` builds, so no breaker outlives the test."""
    yield
    await StorageBackend.close_all()


split_request = HistoryCompactor.split_request

# About 200 tokens a message: ten replayed runs are ~4000 tokens.
_WORDS = "word " * 200


class _Summarizer:
    """Stands in for the summarizer model: records each request and returns a scripted summary."""

    id = "gpt-5"

    def __init__(self, *summaries: str | BaseException) -> None:
        self.summaries = list(summaries) or ["## Goal\nThe summary."]
        self.requests: list[list[Message]] = []

    async def aresponse(self, messages: list[Message], **_: Any) -> SimpleNamespace:
        self.requests.append(messages)
        await asyncio.sleep(0)  # a model call leaves the event loop
        summary = self.summaries.pop(0) if len(self.summaries) > 1 else self.summaries[0]
        if isinstance(summary, BaseException):
            raise summary
        return SimpleNamespace(content=summary)


class _Store:
    """The session's compaction record behind a real StorageDb, and the storage service holding it."""

    def __init__(self, record: dict[str, Any] | None = None) -> None:
        self.backend = StorageBackend()
        self.db = StorageDb(storage=self.backend.client(dict(AGNO_STORAGE_CONFIG)))
        if record is not None:
            self.backend.seed("agno_compactions", "s1", {"session_id": "s1", **record})

    async def record(self) -> dict[str, Any] | None:
        return await self.db.get_compaction_record("s1")


def _history(runs: int, start: int = 0) -> list[Message]:
    messages: list[Message] = []
    for index in range(start, start + runs):
        messages.extend((
            Message(id=f"u{index}", role="user", content=f"question {index} {_WORDS}", from_history=True),
            Message(id=f"a{index}", role="assistant", content=f"answer {index} {_WORDS}", from_history=True),
        ))
    return messages


def _request(history: list[Message], question: str = "current question") -> list[Message]:
    return [Message(role="system", content="You are a kin."), *history, Message(role="user", content=question)]


def _compactor(
    summarizer: _Summarizer, store: _Store, *, compact_at_tokens: int = 2000, uncompacted_runs: int = 2
) -> HistoryCompactor:
    compaction = DkCompaction(
        model=summarizer,  # type: ignore[arg-type]
        compact_at_tokens=compact_at_tokens,
        uncompacted_runs=uncompacted_runs,
        store_compacted_messages=False,
    )
    return HistoryCompactor(compaction=compaction, db=store.db, session_id="s1", model_id="gpt-5")


def _ids(messages: list[Message]) -> list[str]:
    return [message.id for message in messages]


def _measured(messages: list[Message], tools: list[Any] | None = None) -> int:
    """What ``view`` weighs against the threshold: the prefix and the replayed history."""
    prefix, history, _ = split_request(messages)
    return count_tokens([*prefix, *history], tools, "gpt-5")


@pytest.mark.unit
class TestThreshold:
    @pytest.mark.parametrize(
        ("context_window", "ratio", "expected"),
        [
            (1_000_000, 0.9, 900_000),
            (200_000, 0.9, 180_000),
            (1_000_000, 0.7, 700_000),
            (200_000, 0.5, 100_000),
            (7, 0.5, 3),  # truncated, not rounded
            (3, 0.9, 2),
            (1, 0.5, 1),  # never below one
            (0, 0.5, 200_000),  # unknown window
            (-1, 0.9, 200_000),
        ],
    )
    def test_a_share_of_the_window(self, context_window: int, ratio: float, expected: int) -> None:
        assert HistoryCompactor.threshold(context_window, ratio) == expected

    def test_context_sizes_are_shares_of_the_window(self) -> None:
        assert {size.name: size.value for size in ContextSize} == {"LARGE": 0.9, "MEDIUM": 0.7, "SMALL": 0.5}


@pytest.mark.unit
class TestSplitRequest:
    def test_splits_prefix_history_and_current_run(self) -> None:
        history = _history(2)
        prefix_messages = [Message(role="system", content="s"), Message(role="user", content="pinned context")]
        current_messages = [Message(role="user", content="q"), Message(role="assistant", content="tool loop step")]
        prefix, replayed, current = split_request([*prefix_messages, *history, *current_messages])
        assert [a is b for a, b in zip(prefix, prefix_messages, strict=True)] == [True, True]
        assert [a is b for a, b in zip(replayed, history, strict=True)] == [True] * 4
        assert [a is b for a, b in zip(current, current_messages, strict=True)] == [True, True]

    def test_no_history(self) -> None:
        messages = [Message(role="system", content="s"), Message(role="user", content="q")]
        prefix, replayed, current = split_request(messages)
        assert ([m.role for m in prefix], replayed, [m.content for m in current]) == (["system"], [], ["q"])

    def test_a_developer_prompt_is_prefix_like_a_system_prompt(self) -> None:
        """OpenAI's ``developer`` role is the system prompt of newer models: never weighed as the current run."""
        messages = [
            Message(role="system", content="s"),
            Message(role="developer", content="d"),
            Message(role="user", content="q"),
        ]
        prefix, replayed, current = split_request(messages)
        assert ([m.role for m in prefix], replayed, [m.content for m in current]) == (
            ["system", "developer"],
            [],
            ["q"],
        )

    def test_history_ending_the_request_leaves_no_current_run(self) -> None:
        history = _history(2)
        prefix, replayed, current = split_request([Message(role="system", content="s"), *history])
        assert (len(prefix), _ids(replayed), current) == (1, _ids(history), [])

    def test_non_contiguous_history_is_left_alone(self) -> None:
        history = _history(2)
        messages = [*history[:2], Message(role="user", content="injected"), *history[2:]]
        _, replayed, current = split_request(messages)
        assert replayed == []
        assert len(current) == len(messages)


@pytest.mark.unit
class TestView:
    async def test_below_the_threshold_nothing_is_summarized(self) -> None:
        summarizer, store = _Summarizer(), _Store()
        messages = _request(_history(2))
        sent = await _compactor(summarizer, store).view(messages)
        assert [a is b for a, b in zip(sent, messages, strict=True)] == [True] * len(messages)
        assert summarizer.requests == []
        assert store.backend.writes == 0

    async def test_crossing_the_threshold_folds_the_older_history(self) -> None:
        summarizer, store = _Summarizer("## Goal\nFolded."), _Store()
        history = _history(10)
        messages = _request(history)
        run = RunOutput(run_id="run-7", agent_id="a1", session_id="s1")
        sent = await _compactor(summarizer, store).view(messages, run_response=run)

        assert len(summarizer.requests) == 1
        transcript = summarizer.requests[0][-1].content
        assert (transcript.count("## user"), transcript.count("## assistant")) == (8, 8)
        assert "question 7 " in transcript
        assert "question 8 " not in transcript, "the kept tail is not summarized"

        assert sent[0] is messages[0]
        assert (sent[1].role, sent[1].content, sent[1].from_history) == (
            "user",
            f"{SUMMARY_PREFIX}## Goal\nFolded.",
            True,
        )
        assert _ids(sent[2:-1]) == ["u8", "a8", "u9", "a9"], "the last two runs are kept verbatim"
        assert sent[-1] is messages[-1], "the current run is never folded"

        record = await store.record()
        assert record is not None
        assert (record["summary"], record["first_kept_message_id"], record["messages_compacted"]) == (
            "## Goal\nFolded.",
            "u8",
            16,
        )
        assert (record["run_id"], record["tokens_before"]) == ("run-7", _measured(messages))
        assert store.backend.writes == 1

    async def test_agnos_messages_are_never_modified(self) -> None:
        messages = _request(_history(10))
        before = [(m.id, m.role, m.content, m.from_history) for m in messages]
        sent = await _compactor(_Summarizer(), _Store()).view(messages)
        assert sent is not messages
        assert len(messages) == 22
        assert [(m.id, m.role, m.content, m.from_history) for m in messages] == before

    async def test_a_run_folds_once_however_many_model_calls_it_makes(self) -> None:
        summarizer, store = _Summarizer(), _Store()
        compactor = _compactor(summarizer, store)
        history = _history(10)
        first = await compactor.view(_request(history))
        step = Message(role="assistant", content="tool loop step")
        second = await compactor.view([*_request(history), step])
        assert len(summarizer.requests) == 1
        assert second[1].content == first[1].content
        assert _ids(second[2:-2]) == ["u8", "a8", "u9", "a9"]
        assert second[-1] is step
        assert store.backend.writes == 1

    async def test_next_run_reuses_the_stored_record_without_summarizing(self) -> None:
        store = _Store()
        await _compactor(_Summarizer("FIRST"), store).view(_request(_history(10)))
        later = _Summarizer("NEVER ASKED")
        sent = await _compactor(later, store).view(_request(_history(11)))
        assert later.requests == []
        assert sent[1].content == f"{SUMMARY_PREFIX}FIRST"
        assert _ids(sent[2:-1]) == ["u8", "a8", "u9", "a9", "u10", "a10"], "every run since the anchor is replayed"
        assert store.backend.writes == 1

    async def test_the_next_fold_carries_the_previous_summary_forward(self) -> None:
        store = _Store()
        await _compactor(_Summarizer("FIRST SUMMARY"), store).view(_request(_history(10)))
        second = _Summarizer("SECOND SUMMARY")
        sent = await _compactor(second, store).view(_request(_history(20)))
        assert len(second.requests) == 1
        transcript = second.requests[0][-1].content
        assert transcript.startswith(
            "Summary of the conversation before this point:\nFIRST SUMMARY\n\nConversation since then:\n"
            "## user\n\nquestion 8 "
        ), "turns the first fold covered are not summarized again"
        assert "question 7 " not in transcript
        assert "question 18 " not in transcript
        assert sent[1].content == f"{SUMMARY_PREFIX}SECOND SUMMARY"
        assert _ids(sent[2:-1]) == ["u18", "a18", "u19", "a19"]
        record = await store.record()
        assert record is not None
        assert (record["summary"], record["first_kept_message_id"]) == ("SECOND SUMMARY", "u18")

    async def test_a_large_system_prompt_leaves_room_for_fewer_kept_runs(self) -> None:
        """The kept tail shares the threshold with the system prompt: with less room, it keeps less."""
        history = _history(10)
        small = await _compactor(_Summarizer(), _Store()).view(_request(history))
        large = await _compactor(_Summarizer(), _Store()).view([
            Message(role="system", content="rule " * 800),
            *history,
            Message(role="user", content="current question"),
        ])
        assert _ids(small[2:-1]) == ["u8", "a8", "u9", "a9"]
        assert _ids(large[2:-1]) == ["u9", "a9"]

    async def test_a_later_fold_measures_what_the_model_was_sent(self) -> None:
        """The second fold's "before" is the summary and tail the model saw, not the whole stored history."""
        store = _Store()
        await _compactor(_Summarizer("FIRST SUMMARY"), store).view(_request(_history(10)))
        messages = _request(_history(20))
        seen = await _compactor(_Summarizer(), store, compact_at_tokens=10**9).view(messages)
        assert seen[1].content == f"{SUMMARY_PREFIX}FIRST SUMMARY"

        await _compactor(_Summarizer("SECOND SUMMARY"), store).view(messages)

        record = await store.record()
        assert record is not None
        assert record["summary"] == "SECOND SUMMARY"
        assert record["tokens_before"] == count_tokens(seen[:-1], None, "gpt-5")
        assert record["tokens_before"] < count_tokens(messages[:-1], None, "gpt-5")

    async def test_the_summary_call_counts_toward_the_run_metrics(self) -> None:
        class _MeteredSummarizer(_Summarizer):
            async def aresponse(self, messages: list[Message], **kwargs: Any) -> SimpleNamespace:
                response = await super().aresponse(messages, **kwargs)
                response.response_usage = MessageMetrics(input_tokens=1_500, output_tokens=200, total_tokens=1_700)
                return response

            @staticmethod
            def get_provider() -> str:
                return "LiteLLM"

        run = RunOutput(run_id="run-7", agent_id="a1", session_id="s1", metrics=RunMetrics())
        await _compactor(_MeteredSummarizer(), _Store()).view(_request(_history(10)), run_response=run)

        assert run.metrics is not None
        assert (run.metrics.input_tokens, run.metrics.output_tokens) == (1_500, 200)
        assert [(m.id, m.total_tokens) for m in run.metrics.details["compaction_model"]] == [("gpt-5", 1_700)]

    async def test_a_record_whose_anchor_is_gone_fails_open(self) -> None:
        store = _Store({"summary": "stale", "first_kept_message_id": "gone", "messages_compacted": 3})
        messages = _request(_history(3))
        sent = await _compactor(_Summarizer(), store, compact_at_tokens=100_000).view(messages)
        assert _ids(sent) == _ids(messages)

    async def test_a_failed_summary_sends_the_history_uncompacted(self) -> None:
        store = _Store()
        messages = _request(_history(10))
        sent = await _compactor(_Summarizer(RuntimeError("proxy down")), store).view(messages)
        assert _ids(sent) == _ids(messages)
        assert store.backend.writes == 0

    async def test_a_record_that_cannot_be_read_never_fails_the_request_and_is_read_again(self) -> None:
        store = _Store({"summary": "STORED", "first_kept_message_id": "u8", "messages_compacted": 16})
        store.backend.fail_next("GetRecord", StorageBackend.refusal())
        summarizer = _Summarizer()
        compactor = _compactor(summarizer, store, compact_at_tokens=100_000)
        messages = _request(_history(10))
        assert await compactor.view(messages) is messages, "sent as it came"
        sent = await compactor.view(messages)
        assert sent[1].content == f"{SUMMARY_PREFIX}STORED"
        assert _ids(sent[2:-1]) == ["u8", "a8", "u9", "a9"]
        assert summarizer.requests == []

    async def test_a_fold_that_cannot_be_stored_serves_the_run_and_is_repeated_by_the_next(self) -> None:
        store = _Store()
        store.backend.fail_next("UpdateRecord", StorageBackend.refusal())
        sent = await _compactor(_Summarizer("FIRST"), store).view(_request(_history(10)))
        assert sent[1].content == f"{SUMMARY_PREFIX}FIRST"
        assert await store.record() is None

        second = _Summarizer("SECOND")
        sent = await _compactor(second, store).view(_request(_history(10)))
        assert len(second.requests) == 1
        assert sent[1].content == f"{SUMMARY_PREFIX}SECOND"
        record = await store.record()
        assert record is not None
        assert record["summary"] == "SECOND"


@pytest.mark.edge_case
class TestThresholdBoundary:
    """The fold starts when prefix, tools and replayed history reach the threshold; the current run is not weighed."""

    @pytest.mark.parametrize(("margin", "folds"), [(-1, True), (0, True), (1, False)])
    async def test_the_fold_starts_at_exactly_the_threshold(self, margin: int, folds: bool) -> None:
        messages = _request(_history(6))
        summarizer = _Summarizer()
        compactor = _compactor(summarizer, _Store(), compact_at_tokens=_measured(messages) + margin)
        sent = await compactor.view(messages)
        assert len(summarizer.requests) == int(folds)
        assert (len(sent) < len(messages)) is folds

    async def test_the_current_run_is_not_measured(self) -> None:
        tool_loop = Message(role="assistant", content="tool loop output " + _WORDS * 30)
        messages = [*_request(_history(4)), tool_loop]
        threshold = _measured(messages) + 1
        assert count_tokens(messages, None, "gpt-5") > 2 * threshold, "the whole request is far past the threshold"
        summarizer = _Summarizer()
        sent = await _compactor(summarizer, _Store(), compact_at_tokens=threshold).view(messages)
        assert summarizer.requests == []
        assert _ids(sent) == _ids(messages)

    async def test_the_system_prefix_is_measured(self) -> None:
        history = _history(6)
        messages = [Message(role="system", content="You are a kin. " + _WORDS), *history]
        threshold = count_tokens(history, None, "gpt-5") + 1
        summarizer = _Summarizer()
        await _compactor(summarizer, _Store(), compact_at_tokens=threshold).view(messages)
        assert len(summarizer.requests) == 1

    async def test_the_tool_definitions_are_measured(self) -> None:
        tools = [
            {
                "type": "function",
                "function": {
                    "name": "lookup",
                    "description": "Looks a value up. " + _WORDS,
                    "parameters": {"type": "object", "properties": {"q": {"type": "string"}}},
                },
            }
        ]
        messages = _request(_history(6))
        threshold = _measured(messages) + 1
        assert _measured(messages, tools) >= threshold
        without_tools, with_tools = _Summarizer(), _Summarizer()
        await _compactor(without_tools, _Store(), compact_at_tokens=threshold).view(messages)
        await _compactor(with_tools, _Store(), compact_at_tokens=threshold).view(messages, tools)
        assert (len(without_tools.requests), len(with_tools.requests)) == (0, 1)


@pytest.mark.concurrency
class TestConcurrentViews:
    async def test_two_model_calls_of_one_run_fold_once(self) -> None:
        """Parallel member calls of a team share the leader's history: one summary, one write."""
        summarizer, store = _Summarizer("ONCE"), _Store()
        compactor = _compactor(summarizer, store)
        messages = _request(_history(10))
        first, second = await asyncio.gather(compactor.view(messages), compactor.view(messages))
        assert len(summarizer.requests) == 1
        assert first[1].content == second[1].content == f"{SUMMARY_PREFIX}ONCE"
        assert _ids(first[2:-1]) == _ids(second[2:-1]) == ["u8", "a8", "u9", "a9"]
        assert first[-1] is second[-1] is messages[-1]
        assert store.backend.writes == 1


@pytest.mark.unit
class TestForceFold:
    async def test_folds_below_the_threshold(self) -> None:
        summarizer, store = _Summarizer("FORCED"), _Store()
        history = _history(5)
        messages = _request(history)
        sent = await _compactor(summarizer, store, compact_at_tokens=1_000_000).force_fold(messages)
        assert sent is not None
        assert sent[0] is messages[0]
        assert sent[1].content == f"{SUMMARY_PREFIX}FORCED"
        assert _ids(sent[2:-1]) == ["u3", "a3", "u4", "a4"]
        assert sent[-1] is messages[-1]
        record = await store.record()
        assert record is not None
        assert (record["first_kept_message_id"], record["messages_compacted"]) == ("u3", 6)
        assert store.backend.writes == 1

    async def test_nothing_to_fold_returns_none(self) -> None:
        summarizer, store = _Summarizer(), _Store()
        assert await _compactor(summarizer, store).force_fold(_request(_history(2))) is None
        assert summarizer.requests == []
        assert store.backend.writes == 0

    async def test_no_history_returns_none(self) -> None:
        store = _Store()
        assert await _compactor(_Summarizer(), store).force_fold([Message(role="user", content="q")]) is None
        assert store.backend.calls == []

    async def test_a_failed_summary_returns_none(self) -> None:
        store = _Store()
        compactor = _compactor(_Summarizer(RuntimeError("proxy down")), store)
        assert await compactor.force_fold(_request(_history(5))) is None
        assert store.backend.writes == 0

    async def test_an_unreadable_record_returns_none(self) -> None:
        store = _Store()
        store.backend.fail_next("GetRecord", StorageBackend.refusal())
        summarizer = _Summarizer()
        assert await _compactor(summarizer, store).force_fold(_request(_history(5))) is None
        assert summarizer.requests == []


@pytest.mark.edge_case
class TestSummarizerBudget:
    def test_reads_exactly_the_newest_messages_that_fit(self) -> None:
        history = _history(5)
        compaction = DkCompaction(compact_at_tokens=1000)
        sizes = [len(compaction._render(message)) + 2 for message in history]
        compaction.summarize_char_budget = sum(sizes[-3:])
        assert _ids(compaction._trim_for_summary(history)) == ["a3", "u4", "a4"]
        compaction.summarize_char_budget = sum(sizes[-3:]) - 1
        assert _ids(compaction._trim_for_summary(history)) == ["u4", "a4"]

    def test_a_message_larger_than_the_budget_is_still_read(self) -> None:
        compaction = DkCompaction(compact_at_tokens=1000, summarize_char_budget=10)
        assert _ids(compaction._trim_for_summary(_history(5))) == ["a4"]

    def test_a_tool_result_weighs_what_the_summarizer_reads_of_it(self) -> None:
        compaction = DkCompaction(compact_at_tokens=1000, tool_result_chars=100)
        result = Message(id="t0", role="tool", tool_name="lookup", content="z" * 5_000, tool_call_id="c1")
        answer = Message(id="a0", role="assistant", content="Done.")
        compaction.summarize_char_budget = len(compaction._render(result)) + len(compaction._render(answer)) + 4
        assert compaction.summarize_char_budget < 1_000, "the clipped result fits where the whole one would not"
        assert _ids(compaction._trim_for_summary([result, answer])) == ["t0", "a0"]

    def test_everything_is_read_when_it_fits(self) -> None:
        history = _history(3)
        assert _ids(DkCompaction(compact_at_tokens=1000)._trim_for_summary(history)) == _ids(history)


@pytest.mark.unit
class TestBuild:
    @staticmethod
    def _build(**overrides: Any) -> HistoryCompactor:
        kwargs: dict[str, Any] = {
            "summarizer": _Summarizer(),
            "context_window": 1_000_000,
            "summary_context_window": 1_000_000,
            "db": _Store().db,
            "session_id": "s1",
            "model_id": "gpt-5",
            "window_ratio": 0.9,
            "uncompacted_runs": 5,
        }
        return HistoryCompactor.build(**{**kwargs, **overrides})

    async def test_sized_from_the_window(self) -> None:
        compactor = self._build()
        assert compactor.compaction.compact_at_tokens == 900_000
        assert compactor.threshold_tokens == 900_000
        assert compactor.compaction.uncompacted_runs == 5
        assert compactor.compaction.store_compacted_messages is False
        assert compactor.compaction.search_compacted_messages is False
        assert compactor.compaction.summarize_char_budget == 2_000_000
        assert (compactor.session_id, compactor.model_id) == ("s1", "gpt-5")

    async def test_the_output_reserve_comes_off_the_window_before_the_share(self) -> None:
        compactor = self._build(context_window=200_000, max_output=64_000, window_ratio=0.5)
        assert (compactor.threshold_tokens, compactor.compaction.compact_at_tokens) == (68_000, 68_000)

    async def test_the_summarizer_read_is_sized_from_its_own_window(self) -> None:
        compactor = self._build(summary_context_window=300_000)
        assert compactor.compaction.compact_at_tokens == 900_000, "the threshold follows the head model"
        assert compactor.compaction.summarize_char_budget == 600_000

    async def test_the_summarizer_read_never_drops_below_agnos_budget(self) -> None:
        below = DEFAULT_SUMMARIZE_CHAR_BUDGET // 2 - 1
        assert self._build(summary_context_window=below).compaction.summarize_char_budget == (
            DEFAULT_SUMMARIZE_CHAR_BUDGET
        )
        above = DEFAULT_SUMMARIZE_CHAR_BUDGET // 2 + 1
        assert self._build(summary_context_window=above).compaction.summarize_char_budget == 2 * above


@pytest.mark.unit
class TestTokenCalibration:
    """``provider = slope * estimate + overhead``, fitted on recent runs."""

    def test_uncalibrated_is_the_identity(self) -> None:
        calibration = TokenCalibration()
        assert calibration.fit() == (1.0, 0.0)
        assert (calibration.provider_tokens(1234), calibration.estimated_tokens(1234)) == (1234, 1234)

    def test_one_sample_gives_the_overhead(self) -> None:
        calibration = TokenCalibration([(2_000, 19_000)])
        assert calibration.fit() == (1.0, 17_000.0)
        assert calibration.provider_tokens(10_000) == 27_000
        assert calibration.estimated_tokens(27_000) == 10_000

    def test_samples_across_a_fold_are_fitted_by_least_squares(self) -> None:
        """Three requests around a fold: the line of best fit, not a line through two of them."""
        samples = [(20_058, 48_431), (3_214, 20_216), (11_000, 30_000)]
        slope, overhead = TokenCalibration(samples).fit()
        expected = statistics.linear_regression([e for e, _ in samples], [p for _, p in samples])
        assert slope == pytest.approx(expected.slope, rel=1e-9)
        assert overhead == pytest.approx(expected.intercept, rel=1e-9)

    def test_close_samples_keep_slope_one_and_the_newest_overhead(self) -> None:
        calibration = TokenCalibration([(21_000, 50_000), (20_000, 48_000)])
        assert calibration.fit() == (1.0, 28_000.0), "the newest sample, not the largest"

    @pytest.mark.parametrize(
        ("samples", "expected"),
        [
            ([(750, 1_500), (1_000, 2_000)], (2.0, 0.0)),  # spread of exactly 25%: fitted
            ([(751, 1_502), (1_000, 2_000)], (1.0, 1_000.0)),  # one token under: slope one
            ([(1_000, 2_000), (1_000, 3_000)], (1.0, 2_000.0)),  # no spread at all: no division
        ],
    )
    def test_a_slope_needs_estimates_a_quarter_apart(
        self, samples: list[tuple[int, int]], expected: tuple[float, float]
    ) -> None:
        assert TokenCalibration(samples).fit() == pytest.approx(expected)

    @pytest.mark.parametrize(
        ("samples", "expected"),
        [
            ([(1_000, 10_000), (10_000, 500_000)], (3.0, 238_500.0)),
            ([(1_000, 5_000), (10_000, 6_000)], (0.8, 1_100.0)),
            ([(1_000, 9_000), (10_000, 2_000)], (0.8, 1_100.0)),  # a falling line is clamped too
        ],
    )
    def test_an_absurd_slope_is_clamped_and_the_line_still_goes_through_the_mean(
        self, samples: list[tuple[int, int]], expected: tuple[float, float]
    ) -> None:
        assert TokenCalibration(samples).fit() == pytest.approx(expected)

    def test_threshold_maps_back_into_estimate_units(self) -> None:
        calibration = TokenCalibration([(20_058, 48_431), (3_214, 20_216)])
        estimate = calibration.estimated_tokens(600_000)
        assert 600_000 - 3 <= calibration.provider_tokens(estimate) <= 600_000
        assert TokenCalibration([(2_000, 19_000)]).estimated_tokens(10_000) == 1, "never below one"

    def test_keeps_the_four_most_recent_samples(self) -> None:
        calibration = TokenCalibration()
        for index in range(1, 7):
            calibration.add(index * 1_000, index * 2_000)
        assert calibration.samples == [(3_000, 6_000), (4_000, 8_000), (5_000, 10_000), (6_000, 12_000)]


@pytest.mark.validation
class TestStoredSamples:
    """``token_samples`` come back from storage: whatever is there, the calibration is rebuilt or empty."""

    @pytest.mark.parametrize(
        ("stored", "expected"),
        [
            (None, []),
            ([], []),
            ("xy", []),
            ({"a": 1}, []),
            ([[1_000, 2_000], "xy", [0, 5], [5, 0], [-1, 4], [3], [1, 2, 3], (7, 8)], [(1_000, 2_000), (7, 8)]),
            ([[1, 2], [3, 4], [5, 6], [7, 8], [9, 10]], [(3, 4), (5, 6), (7, 8), (9, 10)]),
            (5, []),
            ([[None, 5], ["a", "b"], [float("inf"), 5], [float("nan"), 5], [1_000.0, 2_000.0]], [(1_000, 2_000)]),
        ],
    )
    def test_malformed_entries_are_ignored(self, stored: Any, expected: list[tuple[int, int]]) -> None:
        assert TokenCalibration.from_stored(stored).samples == expected

    def test_each_dropped_entry_is_logged_with_its_content(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            TokenCalibration.from_stored([[1_000, 2_000], ["a", "b"], [0, 5]])
            TokenCalibration.from_stored(5)
            TokenCalibration.from_stored(None)
        assert [record.getMessage() for record in {id(record): record for record in caplog.records}.values()] == [
            "[VALIDATE CALIBRATION-STORED-MALFORMED] Stored token sample dropped: ['a', 'b']",
            "[VALIDATE CALIBRATION-STORED-MALFORMED] Stored token sample dropped: [0, 5]",
            "[VALIDATE CALIBRATION-STORED-MALFORMED] Stored token_samples dropped: 5",
        ]

    @pytest.mark.parametrize("stored", [[["a", "b"]], [[None, 5], [1_000, 2_000]], 5])
    def test_a_value_that_is_not_numeric_pairs_is_ignored(self, stored: Any) -> None:
        samples = TokenCalibration.from_stored(stored).samples
        assert samples in ([], [(1_000, 2_000)])


@pytest.mark.property
class TestTokenCalibrationProperties:
    @settings(max_examples=150, deadline=None)
    @given(st.lists(st.tuples(st.integers(1, 2_000_000), st.integers(1, 4_000_000)), max_size=9))
    def test_the_slope_stays_clamped_whatever_was_observed(self, observed: list[tuple[int, int]]) -> None:
        calibration = TokenCalibration()
        for estimated, provider in observed:
            calibration.add(estimated, provider)
        slope, overhead = calibration.fit()
        assert calibration.samples == observed[-4:]
        assert 0.8 <= slope <= 3.0
        if calibration.samples and slope == 1.0 and len({e for e, _ in calibration.samples}) == 1:  # ruff: ignore[float-equality-comparison] - the untouched default
            assert overhead == calibration.samples[-1][1] - calibration.samples[-1][0]

    @settings(max_examples=150, deadline=None)
    @given(
        st.lists(st.tuples(st.integers(1, 2_000_000), st.integers(1, 4_000_000)), max_size=4),
        st.integers(1, 2_000_000),
    )
    def test_the_threshold_survives_the_trip_into_estimate_units(
        self, samples: list[tuple[int, int]], threshold: int
    ) -> None:
        calibration = TokenCalibration(samples)
        slope, _ = calibration.fit()
        estimate = calibration.estimated_tokens(threshold)
        assert estimate >= 1
        if estimate > 1:
            assert threshold - slope - 2 <= calibration.provider_tokens(estimate) <= threshold + 1


@pytest.mark.unit
class TestCalibratedCompactor:
    @staticmethod
    def _estimate(messages: list[Message]) -> int:
        return count_tokens(messages, None, "gpt-5")

    async def test_a_history_under_the_estimate_but_over_the_provider_count_folds_next_run(self) -> None:
        store = _Store()
        messages = _request(_history(4))
        estimate = self._estimate(messages)
        threshold = estimate + 5_000  # the estimate alone stays under it

        first = _Summarizer()
        first_run = _compactor(first, store, compact_at_tokens=threshold)
        await first_run.view(messages)
        await first_run.observe(messages, None, estimate + 15_000)  # the provider adds a 15k overhead
        assert first.requests == [], "the run was decided before the provider's count was known"
        assert first_run.compaction.compact_at_tokens == 1, (
            "calibrated at once: the 15k overhead alone fills the threshold"
        )
        record = await store.record()
        assert record is not None
        assert record["token_samples"] == [[estimate, estimate + 15_000]]
        assert [type(count) for count in record["token_samples"][0]] == [int, int]
        assert record["summary"] == "", "the samples are stored before any fold"  # ruff: ignore[compare-to-empty-string] - None would be wrong

        second = _Summarizer("FOLDED")
        sent = await _compactor(second, store, compact_at_tokens=threshold).view(_request(_history(4)))
        assert len(second.requests) == 1
        assert sent[1].content == f"{SUMMARY_PREFIX}FOLDED"
        record = await store.record()
        assert record is not None
        assert (record["summary"], record["token_samples"]) == ("FOLDED", [[estimate, estimate + 15_000]])

    async def test_threshold_is_expressed_in_estimate_units(self) -> None:
        samples = [[20_058, 48_431], [3_214, 20_216]]
        store = _Store({"summary": "", "token_samples": samples})
        compactor = _compactor(_Summarizer(), store, compact_at_tokens=600_000)
        await compactor.view(_request(_history(1)))
        line = statistics.linear_regression([e for e, _ in samples], [p for _, p in samples])
        assert compactor.threshold_tokens == 600_000
        assert compactor.compaction.compact_at_tokens == pytest.approx((600_000 - line.intercept) / line.slope, abs=1)

    async def test_calibrates_once_per_run(self) -> None:
        store = _Store()
        compactor = _compactor(_Summarizer(), store)
        messages = _request(_history(1))
        estimate = self._estimate(messages)
        await compactor.observe(messages, None, 0)
        await compactor.observe(messages, None, -5)
        assert store.backend.writes == 0, "a response without a prompt count does not use up the calibration"
        await compactor.observe(messages, None, estimate * 2)
        await compactor.observe(messages, None, estimate * 4)
        assert store.backend.writes == 1
        record = await store.record()
        assert record is not None
        assert record["token_samples"] == [[estimate, estimate * 2]]

    async def test_a_request_estimated_at_zero_is_no_sample(self) -> None:
        """A stored zero estimate is malformed (``from_stored`` drops it): it is never written either."""
        store = _Store()
        compactor = _compactor(_Summarizer(), store)
        await compactor.observe([], None, 500)
        assert (store.backend.writes, compactor.compaction.compact_at_tokens) == (0, 2000)

    async def test_an_explicit_threshold_is_kept_even_at_zero(self) -> None:
        compaction = DkCompaction(model=_Summarizer(), compact_at_tokens=2000)  # type: ignore[arg-type]
        compactor = HistoryCompactor(
            compaction=compaction, db=_Store().db, session_id="s1", model_id="gpt-5", threshold_tokens=0
        )
        assert compactor.threshold_tokens == 0, "only None falls back to compact_at_tokens"

    async def test_a_new_sample_joins_the_stored_ones_and_the_oldest_leaves(self) -> None:
        stored = [[1_000, 2_000], [2_000, 4_100], [3_000, 6_000], [4_000, 8_200]]
        store = _Store({"summary": "S", "first_kept_message_id": "u0", "token_samples": stored})
        compactor = _compactor(_Summarizer(), store, compact_at_tokens=1_000_000)
        messages = _request(_history(1))
        estimate = self._estimate(messages)
        await compactor.view(messages)
        await compactor.observe(messages, None, estimate * 2)
        record = await store.record()
        assert record is not None
        assert record["token_samples"] == [*stored[1:], [estimate, estimate * 2]]
        assert (record["summary"], record["first_kept_message_id"]) == ("S", "u0")

    @pytest.mark.parametrize("rpc", ["GetRecord", "UpdateRecord"])
    async def test_a_failing_store_never_fails_the_run(self, rpc: str) -> None:
        store = _Store()
        store.backend.fail_next(rpc, StorageBackend.refusal())
        await _compactor(_Summarizer(), store).observe(_request(_history(1)), None, 50_000)
        assert await store.record() is None

    @pytest.mark.regression
    async def test_an_unreadable_record_is_never_overwritten(self) -> None:
        """Regression: a failed read cached "no record" and the calibration write dropped the summary."""
        store = _Store({"summary": "S", "first_kept_message_id": "m1"})
        compactor = _compactor(_Summarizer(), store)
        messages = _request(_history(1))

        store.backend.fail_next("GetRecord", StorageBackend.refusal(), StorageBackend.refusal())
        assert await compactor.view(messages) is messages, "sent uncompacted"
        await compactor.observe(messages, None, 50_000)
        assert store.backend.writes == 0

        again = _compactor(_Summarizer(), store)
        store.backend.fail_next("GetRecord", StorageBackend.refusal())
        assert await again.view(messages) is messages
        await again.observe(messages, None, 50_000)  # the record is read again, and found
        record = await store.record()
        assert record is not None
        assert (record["summary"], record["first_kept_message_id"]) == ("S", "m1")
        assert record["token_samples"] == [[self._estimate(messages), 50_000]]

    async def test_calibration_keeps_a_fold_another_turn_stored(self) -> None:
        store = _Store()
        compactor = _compactor(_Summarizer(), store)
        messages = _request(_history(1))
        await compactor.view(messages)
        await store.db.upsert_compaction_record("s1", {"summary": "newer fold", "first_kept_message_id": "m1"})
        await compactor.observe(messages, None, 50_000)
        record = await store.record()
        assert record is not None
        assert (record["summary"], record["first_kept_message_id"]) == ("newer fold", "m1")
        assert record["token_samples"] == [[self._estimate(messages), 50_000]]

    async def test_a_fallback_response_does_not_calibrate_but_the_next_head_response_does(self) -> None:
        store = _Store()
        compactor = _compactor(_Summarizer(), store)
        messages = _request(_history(1))
        await compactor.observe(messages, None, 90_000, calibrate=False)
        assert await store.record() is None
        await compactor.observe(messages, None, 50_000)
        record = await store.record()
        assert record is not None
        assert record["token_samples"] == [[self._estimate(messages), 50_000]]


@pytest.mark.edge_case
class TestMidRunFold:
    """A tool loop growing past the threshold folds the history on the provider's count."""

    @staticmethod
    async def _measured(summarizer: _Summarizer, store: _Store) -> tuple[HistoryCompactor, list[Message]]:
        compactor = _compactor(summarizer, store, compact_at_tokens=1_000_000)
        messages = _request(_history(4))
        await compactor.view(messages)
        assert summarizer.requests == [], "the first call is under the threshold"
        return compactor, messages

    @pytest.mark.parametrize(("provider_tokens", "folds"), [(999_999, False), (1_000_000, True), (1_000_001, True)])
    async def test_a_count_reaching_the_threshold_folds_once(self, provider_tokens: int, folds: bool) -> None:
        summarizer = _Summarizer("MID-RUN")
        compactor, messages = await self._measured(summarizer, _Store())
        await compactor.observe(messages, None, provider_tokens, calibrate=False)
        sent = await compactor.view(messages)
        again = await compactor.view(messages)
        assert len(summarizer.requests) == int(folds)
        if folds:
            assert sent[1].content == again[1].content == f"{SUMMARY_PREFIX}MID-RUN"
            assert _ids(sent[2:-1]) == ["u2", "a2", "u3", "a3"]
        else:
            assert _ids(sent) == _ids(messages)

    async def test_a_later_response_crossing_the_threshold_folds(self) -> None:
        """The first response calibrates under the threshold; the tool loop's later count is the one that crosses."""
        summarizer = _Summarizer("MID-RUN")
        compactor, messages = await self._measured(summarizer, _Store())
        await compactor.observe(messages, None, 400_000)
        assert _ids(await compactor.view(messages)) == _ids(messages), "400k of 1M: nothing to fold yet"

        await compactor.observe(messages, None, 1_000_000)
        sent = await compactor.view(messages)

        assert len(summarizer.requests) == 1
        assert sent[1].content == f"{SUMMARY_PREFIX}MID-RUN"

    async def test_a_failed_mid_run_fold_is_not_retried_on_every_call(self) -> None:
        summarizer = _Summarizer(RuntimeError("summarizer down"))
        compactor, messages = await self._measured(summarizer, _Store())
        for _ in range(3):
            await compactor.observe(messages, None, 2_000_000)
            assert _ids(await compactor.view(messages)) == _ids(messages), "sent uncompacted"
        assert len(summarizer.requests) == 1, "a run whose context stays full is not summarized on every call"

    async def test_a_fallback_count_folds_but_never_calibrates(self) -> None:
        store = _Store()
        summarizer = _Summarizer()
        compactor, messages = await self._measured(summarizer, store)
        await compactor.observe(messages, None, 1_000_001, calibrate=False)
        await compactor.view(messages)
        assert len(summarizer.requests) == 1
        record = await store.record()
        assert record is not None
        assert record["token_samples"] is None, "a fallback model's tokenizer never calibrates the session"


@pytest.mark.regression
class TestSummarizerTranscript:
    """The summarizer reads tool results as the agent saw them, not clipped at Agno's 20k."""

    @staticmethod
    def _delegation(report: str) -> list[Message]:
        call = {"id": "c1", "type": "function", "function": {"name": "delegate_task_to_member", "arguments": "{}"}}
        return [
            Message(id="u0", role="user", content="Ask the expert for the report", from_history=True),
            Message(id="a0", role="assistant", content=None, tool_calls=[call], from_history=True),
            Message(
                id="t0",
                role="tool",
                content=report,
                tool_call_id="c1",
                tool_name="delegate_task_to_member",
                from_history=True,
            ),
            Message(id="a1", role="assistant", content="Here is the report.", from_history=True),
        ]

    async def _transcript(self, report: str) -> str:
        summarizer = _Summarizer()
        history = [*self._delegation(report), *_history(2, start=1)]
        compactor = _compactor(summarizer, _Store(), compact_at_tokens=1_000_000, uncompacted_runs=1)
        await compactor.force_fold(_request(history))
        return summarizer.requests[0][-1].content

    async def test_a_long_member_result_reaches_the_summarizer_whole(self) -> None:
        transcript = await self._transcript("z" * 39_000 + " SLA 99.9% END-OF-REPORT")
        assert "## tool (delegate_task_to_member)\n\n" + "z" * 39_000 + " SLA 99.9% END-OF-REPORT" in transcript
        assert "**calls** `delegate_task_to_member`: {}" in transcript
        assert "clipped" not in transcript

    async def test_the_summarizer_reads_only_the_newest_folded_messages_that_fit_its_budget(self) -> None:
        summarizer = _Summarizer()
        compactor = _compactor(summarizer, _Store(), compact_at_tokens=1_000_000, uncompacted_runs=1)
        history = _history(4)
        sizes = {m.id: len(compactor.compaction._render(m)) + 2 for m in history}
        compactor.compaction.summarize_char_budget = sizes["u2"] + sizes["a2"]

        await compactor.force_fold(_request(history))

        transcript = summarizer.requests[0][-1].content
        assert ("question 2 " in transcript, "answer 2 " in transcript) == (True, True)
        assert [f"{kind} {i} " in transcript for i in (0, 1) for kind in ("question", "answer")] == [False] * 4

    @pytest.mark.parametrize(
        ("length", "note"),
        [(150_000, None), (150_001, "[clipped, 1 more characters]"), (160_000, "[clipped, 10000 more characters]")],
    )
    async def test_a_runaway_result_is_clipped_where_the_agent_was(self, length: int, note: str | None) -> None:
        transcript = await self._transcript("z" * length)
        assert transcript.count("z") == 150_000
        if note is None:
            assert "clipped" not in transcript
        else:
            assert "z" * 100 + f"\n... {note}\n\n## assistant" in transcript

    @pytest.mark.parametrize(
        ("message", "rendered"),
        [
            (Message(role="tool", content="result", tool_call_id="c1"), "## tool\n\nresult"),
            (Message(role="tool", content="result", tool_name="lookup"), "## tool (lookup)\n\nresult"),
            (Message(role="tool", content="", tool_name="lookup"), "## tool (lookup)"),
            (
                Message(role="tool", content="z" * 12, tool_name="f"),
                "## tool (f)\n\nzzzzzzzzzz\n... [clipped, 2 more characters]",
            ),
            (Message(role="user", content="z" * 12), "## user\n\nzzzzzzzzzzzz"),
        ],
    )
    def test_only_tool_results_are_clipped(self, message: Message, rendered: str) -> None:
        assert DkCompaction(compact_at_tokens=1, tool_result_chars=10)._render(message) == rendered

    async def test_the_prompt_is_agnos(self) -> None:
        summarizer = _Summarizer()
        compactor = _compactor(summarizer, _Store(), compact_at_tokens=1_000_000, uncompacted_runs=1)
        await compactor.force_fold(_request(_history(3)))
        system, transcript = summarizer.requests[0]
        assert (system.role, system.content) == (
            "system",
            DEFAULT_COMPACTION_PROMPT.format(length_rule=LENGTH_RULE_COMPACT),
        )
        assert transcript.role == "user"
        assert transcript.content.startswith("## user\n\nquestion 0 ")
        assert "question 2 " not in transcript.content


@pytest.mark.parity
class TestOverBothStorages:
    """The fold and its samples are read back the same over the local storage and the storage service."""

    @pytest.fixture(params=["default", "grpc"])
    async def db(self, request: pytest.FixtureRequest, tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> StorageDb:
        if request.param == "grpc":
            return _Store().db
        monkeypatch.chdir(tmp_path)  # DefaultStorage persists to a JSON file in the working directory
        return StorageDb(
            storage=DefaultStorage("missions:m1", "setups:s", "setup_versions:v", dict(AGNO_STORAGE_CONFIG))
        )

    async def test_a_fold_is_stored_and_reused_by_the_next_run(self, db: StorageDb) -> None:
        store = SimpleNamespace(db=db)
        first_run = _compactor(_Summarizer("## Goal\nFolded."), store)  # type: ignore[arg-type]
        messages = _request(_history(10))
        estimate = count_tokens(messages, None, "gpt-5")
        await first_run.view(messages)
        await first_run.observe(messages, None, estimate)  # a provider agreeing with the estimate moves nothing

        later = _Summarizer()
        next_run = _compactor(later, store)  # type: ignore[arg-type]
        sent = await next_run.view(_request(_history(11)))
        record = await db.get_compaction_record("s1")
        assert record is not None
        assert (record["summary"], record["first_kept_message_id"], record["messages_compacted"]) == (
            "## Goal\nFolded.",
            "u8",
            16,
        )
        assert record["token_samples"] == [[estimate, estimate]]
        assert [type(count) for count in record["token_samples"][0]] == [int, int]
        assert later.requests == []
        assert sent[1].content == f"{SUMMARY_PREFIX}## Goal\nFolded."
        assert _ids(sent[2:-1]) == ["u8", "a8", "u9", "a9", "u10", "a10"]


@pytest.mark.smoke
class TestRealSummarizerModel:
    """The fold through a real ``SafeLiteLLM`` summarizer: only the proxy's completion is scripted."""

    async def test_the_summary_of_a_real_model_call_replaces_the_history(self) -> None:
        from litellm.types.utils import Choices, ModelResponse, Usage
        from litellm.types.utils import Message as LiteLLMMessage

        from digitalkin.community.agno.safe_litellm import SafeLiteLLM

        requests: list[dict[str, Any]] = []

        class _Proxy:
            @staticmethod
            async def acompletion(**kwargs: Any) -> ModelResponse:
                requests.append(kwargs)
                return ModelResponse(
                    id="summary-1",
                    model="claude-haiku-5.5",
                    choices=[
                        Choices(
                            index=0,
                            finish_reason="stop",
                            message=LiteLLMMessage(role="assistant", content="## Goal\nWritten by the model."),
                        )
                    ],
                    usage=Usage(prompt_tokens=900, completion_tokens=12, total_tokens=912),
                )

        summarizer = SafeLiteLLM(id="claude-haiku-5.5", append_trailing_user_message=False, temperature=0.2)
        summarizer.get_client = lambda: _Proxy  # type: ignore[method-assign]
        store = _Store()
        compactor = HistoryCompactor.build(
            summarizer=summarizer,
            context_window=10_000,
            summary_context_window=200_000,
            db=store.db,
            session_id="s1",
            model_id="gpt-5",
            window_ratio=0.2,
            uncompacted_runs=2,
        )
        sent = await compactor.view(_request(_history(10)))

        assert sent[1].content == f"{SUMMARY_PREFIX}## Goal\nWritten by the model."
        assert _ids(sent[2:-1]) == ["u8", "a8", "u9", "a9"]
        assert len(requests) == 1
        system, transcript = requests[0]["messages"]
        assert system["role"] == "system"
        assert (transcript["role"], transcript["content"].count("## user")) == ("user", 8)
        assert requests[0]["temperature"] == 0.2  # ruff: ignore[float-equality-comparison] - passed through, never computed
        record = await store.record()
        assert record is not None
        assert record["summary"] == "## Goal\nWritten by the model."


@pytest.mark.unit
class TestAdapterEvents:
    """Agno's own compaction events reach the DigitalKin stream as custom events."""

    def test_compaction_completed(self) -> None:
        event = CompactionCompletedEvent(
            run_id="r1", agent_id="a1", messages_compacted=3, tokens_before=900, tokens_after=100, archived=False
        )
        [out] = AgnoStreamAdapter().to_digitalkin_events(event)
        assert out.name == "compaction_completed"
        assert out.value == {"messages_compacted": 3, "tokens_before": 900, "tokens_after": 100, "archived": False}

    def test_compaction_started(self) -> None:
        [out] = AgnoStreamAdapter().to_digitalkin_events(CompactionStartedEvent(run_id="r1", agent_id="a1"))
        assert (out.name, out.value) == ("compaction_started", {})
