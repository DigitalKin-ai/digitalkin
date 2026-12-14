"""AG-UI producer hot path: what one agno event costs in frames, time and memory.

Each case drives the production chain ``AgnoStreamAdapter`` → ``AgUiMixin`` → ``AgUiOutput.model_dump`` →
``Struct.update`` — what ``ModuleRunner._on_output`` does before every XADD — with real ``agno`` event objects.

Wall-clock numbers depend on the machine, so none is asserted: they are written to ``DIGITALKIN_AGUI_BENCH_OUT``
(JSON) when set, to diff a run before and after a change. What is asserted holds on any machine:

- write amplification: a streamed token is exactly one frame, a whole run a fixed number of them;
- the cost of a token does not grow with the length of the run (same process, early window against late);
- neither a long run nor many runs on the same adapter and mixin leave memory behind.
"""

from __future__ import annotations

import collections
import logging
import statistics
import time
import types
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pytest
from agno.models.message import Citations, UrlCitation
from agno.models.response import ToolExecution
from agno.run import agent as agno_events
from google.protobuf import struct_pb2
from tests.performances.perf_support import Bench, PytestLogCapture, SdkMemory

from digitalkin.community.agno.agno_adapter import AgnoStreamAdapter
from digitalkin.mixins.agui_mixin import AgUiMixin

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = [pytest.mark.comp_mixins, pytest.mark.performance, pytest.mark.timeout(300)]


@pytest.fixture(autouse=True)
def _production_log_level() -> Iterator[None]:
    """Run at INFO like a deployed module: at DEBUG the JSON formatter dominates every measurement."""
    dk_logger = logging.getLogger("digitalkin")
    previous = dk_logger.level
    dk_logger.setLevel(logging.INFO)
    yield
    dk_logger.setLevel(previous)


@dataclass
class SourceCitation(agno_events.CustomEvent):
    """The custom event agno builds when a tool yields a ``source_citation``."""

    name: str = "source_citation"
    value: Any = None


class Sink:
    """Module context whose ``send_message`` serialises like ``ModuleRunner._on_output`` and counts by protocol."""

    def __init__(self) -> None:
        self.protocols: collections.Counter[str] = collections.Counter()
        self.count = 0
        self.callbacks = types.SimpleNamespace(send_message=self.send_message, logger=logging.getLogger("bench"))
        self.session = types.SimpleNamespace(current_ids=dict, job_id="task-perf")
        self.agui_run: Any = None

    async def send_message(self, output: Any) -> None:
        wire = struct_pb2.Struct()
        wire.update(output.model_dump(mode="json"))
        self.protocols[wire["root"]["protocol"]] += 1
        self.count += 1


class Trigger(AgUiMixin):
    """Concrete mixin host."""


class Producer:
    """One adapter and one mixin feeding one sink, as a trigger handler holds them."""

    def __init__(self) -> None:
        self.adapter, self.trigger, self.sink = AgnoStreamAdapter(), Trigger(), Sink()

    async def feed(self, agno_event: Any) -> int:
        """Convert and send one agno event.

        Returns:
            The number of frames it put on the stream.
        """
        before = self.sink.count
        for dk_event in self.adapter.to_digitalkin_events(agno_event):
            await self.trigger.send_message(self.sink, dk_event)  # type: ignore[arg-type]
        return self.sink.count - before

    async def run(self, events: list[Any]) -> None:
        for agno_event in events:
            await self.feed(agno_event)
        for dk_event in self.adapter.flush():
            await self.trigger.send_message(self.sink, dk_event)  # type: ignore[arg-type]

    @staticmethod
    def representative_run(index: int) -> list[Any]:
        """Reasoning, text, 3 tools, 1 subagent, 3 tool sources, 2 model-native sources and a tail of text.

        The model cites ``https://docs.example.com/shared`` in every run, and twice in this one: a source is shown
        once per run (``AgnoStreamAdapter._citations``: "not yet emitted in this run"), so every run shows it again.

        Returns:
            The agno events of the run, in order.
        """
        run_id, sub_id = f"r{index}", f"sub{index}"
        events: list[Any] = [agno_events.RunStartedEvent(run_id=run_id, session_id="s1")]
        events += [agno_events.RunContentEvent(run_id=run_id, reasoning_content="think ") for _ in range(10)]
        events += [agno_events.RunContentEvent(run_id=run_id, content="tok ") for _ in range(30)]
        for number in range(3):
            tool = ToolExecution(
                tool_call_id=f"{run_id}-t{number}", tool_name="search", tool_args={"q": "x"}, result="ok"
            )
            events.append(agno_events.ToolCallStartedEvent(run_id=run_id, tool=tool))
            events.append(agno_events.ToolCallCompletedEvent(run_id=run_id, tool=tool))
        events.append(agno_events.RunStartedEvent(run_id=sub_id, parent_run_id=run_id, agent_name="member"))
        events += [agno_events.RunContentEvent(run_id=sub_id, parent_run_id=run_id, content="sub ") for _ in range(5)]
        events.append(agno_events.RunCompletedEvent(run_id=sub_id, parent_run_id=run_id, content="done"))
        events += [
            SourceCitation(
                run_id=run_id,
                value={"url": f"https://example.com/{index}/{source}", "title": "T", "description": "D"},
            )
            for source in range(3)
        ]
        shared = UrlCitation(url="https://docs.example.com/shared", title="Shared")
        own = UrlCitation(url=f"https://example.com/{index}/native", title="N")
        events.append(
            agno_events.RunContentEvent(run_id=run_id, content="cited ", citations=Citations(urls=[shared, own]))
        )
        events.append(agno_events.RunContentEvent(run_id=run_id, content="again ", citations=Citations(urls=[shared])))
        events += [agno_events.RunContentEvent(run_id=run_id, content="tail ") for _ in range(10)]
        events.append(agno_events.RunCompletedEvent(run_id=run_id, content="final"))
        return events

    @staticmethod
    def paused_run(index: int) -> list[Any]:
        """A run that ends on an external-tool HITL pause.

        Returns:
            The agno events of the run, in order.
        """
        run_id = f"p{index}"
        tool = ToolExecution(
            tool_call_id=f"{run_id}-ext", tool_name="front_tool", tool_args={}, external_execution_required=True
        )
        return [
            agno_events.RunStartedEvent(run_id=run_id, session_id="s1"),
            agno_events.RunContentEvent(run_id=run_id, content="before pause"),
            agno_events.RunPausedEvent(run_id=run_id, tools=[tool], requirements=[]),
        ]


@pytest.mark.performance
@pytest.mark.contract
class TestWriteAmplification:
    """How many frames, hence XADDs, one agno event costs."""

    @pytest.mark.parametrize(
        ("field", "protocol", "opening"),
        [
            ("content", "agui_text_message_content", {"agui_text_message_start": 1}),
            (
                "reasoning_content",
                "agui_reasoning_message_content",
                {"agui_reasoning_start": 1, "agui_reasoning_message_start": 1},
            ),
        ],
    )
    async def test_streamed_token_is_one_frame_once_its_message_is_open(
        self, field: str, protocol: str, opening: dict[str, int]
    ) -> None:
        producer = Producer()
        await producer.feed(agno_events.RunStartedEvent(run_id="r", session_id="s1"))
        after_start = dict(producer.sink.protocols)

        per_token = [
            await producer.feed(agno_events.RunContentEvent(run_id="r", **{field: "tok "})) for _ in range(3000)
        ]

        assert per_token == [len(opening) + 1] + [1] * 2999
        assert after_start == {"agui_run_started": 1, "agui_state_snapshot": 1}
        assert dict(producer.sink.protocols) == {**after_start, **opening, protocol: 3000}

    async def test_representative_run_costs_a_fixed_number_of_frames(self) -> None:
        producer = Producer()

        await producer.run(Producer.representative_run(0))
        first = dict(producer.sink.protocols)
        await producer.run(Producer.representative_run(1))

        # 57 streamed tokens are 57 content frames; 5 distinct sources are 5 activity snapshots, in each run: the
        # source the model cites twice is shown once per run. The shared state is sent whole once, then as 9 deltas
        # (3 tool starts, 3 tool ends, the subagent's start and end, the run's end): never per token.
        assert first == {
            "agui_run_started": 1,
            "agui_state_snapshot": 1,
            "agui_reasoning_start": 1,
            "agui_reasoning_message_start": 1,
            "agui_reasoning_message_content": 10,
            "agui_reasoning_message_end": 1,
            "agui_reasoning_end": 1,
            "agui_text_message_start": 3,
            "agui_text_message_content": 47,
            "agui_text_message_end": 3,
            "agui_tool_call_start": 3,
            "agui_tool_call_args": 3,
            "agui_tool_call_end": 3,
            "agui_tool_call_result": 3,
            "agui_subagent_started": 1,
            "agui_subagent_finished": 1,
            "agui_activity_snapshot": 5,
            "agui_state_delta": 9,
            "agui_run_finished": 1,
        }
        assert dict(producer.sink.protocols) == {protocol: 2 * count for protocol, count in first.items()}


@pytest.mark.performance
class TestSteadyStateCost:
    """Latency of the producer; only its shape over a run is asserted."""

    @pytest.mark.parametrize("field", ["content", "reasoning_content"])
    async def test_cost_of_a_token_does_not_grow_with_the_length_of_the_run(self, field: str) -> None:
        producer = Producer()
        await producer.feed(agno_events.RunStartedEvent(run_id="r", session_id="s1"))
        samples: list[int] = []
        clock = time.perf_counter_ns

        for _ in range(12_000):
            event = agno_events.RunContentEvent(run_id="r", **{field: "tok "})
            start = clock()
            await producer.feed(event)
            samples.append(clock() - start)

        early, late = statistics.median(samples[500:2500]), statistics.median(samples[9500:11_500])
        Bench.record(f"TOKEN_{field.upper()}", samples[500:])
        assert producer.sink.count == 12_000 + (4 if field == "reasoning_content" else 3)
        assert late < early * 3, f"token 10000 costs {late / early:.1f}x token 1000: per-token work grows with the run"

    async def test_every_fresh_run_costs_the_same_frames_and_its_per_event_latency_is_benchmarked(self) -> None:
        samples: list[int] = []
        clock = time.perf_counter_ns
        frames: list[int] = []
        for index in range(200):
            producer = Producer()
            for agno_event in Producer.representative_run(index):
                start = clock()
                await producer.feed(agno_event)
                samples.append(clock() - start)
            frames.append(producer.sink.count)

        # Latency goes to ``DIGITALKIN_AGUI_BENCH_OUT`` only; what holds on any machine is the frame count of each run.
        Bench.record("FULL_RUN_PER_AGNO_EVENT", samples[len(samples) // 10 :])
        assert frames == [98] * 200
        assert len(samples) == 200 * 70


@pytest.mark.performance
@pytest.mark.stability
class TestMemory:
    """Per-run and per-token state is released: the producer can live as long as the process.

    Only blocks allocated under SDK or ``agno`` frames count (``SdkMemory``). Measured noise: ~30 blocks over
    10 000 tokens; ~215 blocks and ~10 KB over 200 runs, growing slower than the run count (protobuf and pydantic
    internals reached through the sink's ``Struct.update``). The bounds sit well above it and well below a leak: one
    object kept per token is 10 000 blocks, one pointer per token 80 KB; the smallest per-run state the producer
    holds (a run state, a tool-call table) is at least 3 blocks, 600 over 200 runs.
    """

    async def test_long_run_keeps_nothing_per_token(self) -> None:
        producer = Producer()
        await producer.feed(agno_events.RunStartedEvent(run_id="r", session_id="s1"))
        memory = SdkMemory("agno")

        async def stream(count: int) -> None:
            for _ in range(count):
                await producer.feed(agno_events.RunContentEvent(run_id="r", content="tok "))

        await stream(2000)
        with PytestLogCapture.detached(), memory.tracing():
            await stream(500)
            memory.mark()
            await stream(10_000)
            memory.mark()

        grown_bytes, grown_blocks = memory.growth()
        Bench.save("MEMORY_10K_TOKENS", {"growth_b": grown_bytes, "growth_blocks": grown_blocks})
        assert producer.sink.protocols["agui_text_message_content"] == 12_500
        assert grown_blocks < 1000, f"+{grown_blocks} live blocks over 10 000 tokens of one run"
        assert grown_bytes < 32 * 1024, f"+{grown_bytes} B over 10 000 tokens: {grown_bytes / 10_000:.1f} B per token"

    async def test_memory_is_flat_over_runs_on_the_same_adapter_and_mixin(self) -> None:
        producer = Producer()
        memory = SdkMemory("agno")

        async def batch(start: int, count: int) -> None:
            for index in range(start, start + count):
                await producer.run(Producer.representative_run(index))
                if index % 10 == 0:
                    await producer.run(Producer.paused_run(index))

        await batch(0, 60)
        with PytestLogCapture.detached(), memory.tracing():
            await batch(60, 20)
            memory.mark()
            await batch(80, 200)
            memory.mark()

        grown_bytes, grown_blocks = memory.growth()
        Bench.save("MEMORY_200_RUNS", {"growth_b": grown_bytes, "growth_blocks": grown_blocks})
        # 280 full runs plus the 28 paused ones (every 10th index), which start but do not finish.
        assert producer.sink.protocols["agui_run_finished"] == 280
        assert producer.sink.protocols["agui_run_started"] == 308
        assert grown_blocks < 600, f"per-run state leaks: +{grown_blocks} live blocks over 200 runs"
        assert grown_bytes < 40 * 1024, f"per-run state leaks: +{grown_bytes} B over 200 runs"
