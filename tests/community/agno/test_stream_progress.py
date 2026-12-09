"""StreamProgress: what one streamed model call received, for diagnosing a slow or cut call."""

from __future__ import annotations

from typing import Any

import pytest
from agno.models.response import ModelResponse

from digitalkin.community.agno.stream_progress import StreamProgress

pytestmark = [pytest.mark.comp_community]


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """A settable monotonic clock: tests write the next reading."""
    readings: list[float] = [100.0]
    monkeypatch.setattr("digitalkin.community.agno.stream_progress.time.monotonic", lambda: readings[0])
    return readings


@pytest.mark.unit
class TestTiming:
    """When things arrived: elapsed time, the first chunk, and the longest silence, the current one included."""

    def test_a_call_that_received_nothing_says_so(self, clock: list[float]) -> None:
        progress = StreamProgress()
        clock[0] = 220.4

        assert progress.elapsed() == pytest.approx(120.4)
        assert progress.summary() == (
            "120.4s, first chunk never, longest silence 120.4s, 0 chunks, text 0 chars, reasoning 0 chars, "
            "tool calls none"
        )

    def test_the_longest_silence_is_kept_not_the_latest(self, clock: list[float]) -> None:
        """Gaps of 2 s (before the first chunk), 47 s and 1 s, then 9 s of silence since the last chunk."""
        progress = StreamProgress()
        for reading in (102.0, 149.0, 150.0):
            clock[0] = reading
            progress.see(ModelResponse(content="x"))
        clock[0] = 159.0

        assert progress.summary() == (
            "59.0s, first chunk at 2.0s, longest silence 47.0s, 3 chunks, text 3 chars, reasoning 0 chars, "
            "tool calls none"
        )

    def test_the_silence_since_the_last_chunk_counts_once_it_is_the_longest(self, clock: list[float]) -> None:
        """Reading the summary does not record that silence: the next chunk does."""
        progress = StreamProgress()
        clock[0] = 101.0
        progress.see(ModelResponse(content="x"))
        clock[0] = 221.0

        assert progress.summary() == (
            "121.0s, first chunk at 1.0s, longest silence 120.0s, 1 chunks, text 1 chars, reasoning 0 chars, "
            "tool calls none"
        )
        assert progress.silence == pytest.approx(1.0)
        clock[0] = 222.0
        progress.see(ModelResponse(content="y"))
        clock[0] = 223.0
        assert progress.summary() == (
            "123.0s, first chunk at 1.0s, longest silence 121.0s, 2 chunks, text 2 chars, reasoning 0 chars, "
            "tool calls none"
        )


@pytest.mark.edge_case
class TestWhatArrived:
    """What the chunks carried: text, reasoning, and each tool call's name and argument size."""

    def test_text_reasoning_and_tool_call_arguments_are_counted(self, clock: list[float]) -> None:
        progress = StreamProgress()
        clock[0] = 102.0
        progress.see(ModelResponse(reasoning_content="think"))
        clock[0] = 103.0
        progress.see(ModelResponse(content="Hello"))
        clock[0] = 150.0
        progress.see(
            ModelResponse(tool_calls=[{"index": 0, "function": {"name": "services_manager", "arguments": '{"ac'}}])
        )
        clock[0] = 151.0
        progress.see(ModelResponse(tool_calls=[{"index": 0, "function": {"arguments": 'tion": 1}'}}]))
        clock[0] = 160.0

        assert progress.summary() == (
            "60.0s, first chunk at 2.0s, longest silence 47.0s, 4 chunks, text 5 chars, reasoning 5 chars, "
            "tool calls services_manager (13 chars of arguments)"
        )

    @pytest.mark.parametrize(
        ("chunks", "calls"),
        [
            pytest.param(
                [
                    [
                        {"index": 0, "function": {"name": "load", "arguments": "{}"}},
                        {"index": 1, "function": {"name": "search", "arguments": '{"q"'}},
                    ],
                    [{"index": 1, "function": {"arguments": ': "x"}'}}],
                ],
                "load (2 chars of arguments), search (10 chars of arguments)",
                id="parallel-calls-told-apart-by-index",
            ),
            pytest.param(
                [[{"function": {"arguments": "{"}}], [{"function": {"name": "search", "arguments": "}"}}]],
                "search (2 chars of arguments)",
                id="no-index-is-call-zero-and-a-late-name-labels-it",
            ),
            pytest.param(
                [[{"index": 3, "function": {"arguments": '{"a": 1}'}}]],
                "? (8 chars of arguments)",
                id="a-call-never-named",
            ),
            pytest.param(
                [[{"index": 0}, {"index": 1, "function": None}, {"index": 2, "function": {"name": "ping"}}]],
                "? (0 chars of arguments), ? (0 chars of arguments), ping (0 chars of arguments)",
                id="no-function-or-no-arguments",
            ),
            pytest.param(
                [
                    [{"index": 0, "function": {"name": "load", "arguments": "{}"}}],
                    [{"index": 0, "function": {"name": "", "arguments": None}}],
                ],
                "load (2 chars of arguments)",
                id="an-empty-name-does-not-erase-the-known-one",
            ),
        ],
    )
    def test_tool_calls_are_accounted_per_index(
        self, chunks: list[list[dict[str, Any]]], calls: str, clock: list[float]
    ) -> None:
        progress = StreamProgress()
        for tool_calls in chunks:
            progress.see(ModelResponse(tool_calls=tool_calls))

        assert clock == [100.0]
        assert progress.summary() == (
            f"0.0s, first chunk at 0.0s, longest silence 0.0s, {len(chunks)} chunks, text 0 chars, "
            f"reasoning 0 chars, tool calls {calls}"
        )

    def test_content_that_is_not_text_counts_as_a_chunk_only(self, clock: list[float]) -> None:
        """A structured or empty delta still proves the provider is alive, so it resets the silence."""
        progress = StreamProgress()
        clock[0] = 150.0
        progress.see(ModelResponse(content={"answer": 42}, reasoning_content=None))
        clock[0] = 151.0
        progress.see(ModelResponse())
        clock[0] = 152.0

        assert progress.summary() == (
            "52.0s, first chunk at 50.0s, longest silence 50.0s, 2 chunks, text 0 chars, reasoning 0 chars, "
            "tool calls none"
        )
