"""StepTimer: named ns-resolution marks rendered as one ``[perf]`` log line.

Contract (module and method docstrings): ``mark`` records a step "with its delta from the previous mark";
``log`` emits one line ``prefix: step1=Xms step2=Yms ... total=Zms task_id=...``; ``total_ms`` is the time
"across all marks"; ``elapsed_now_ms`` is the time since construction "independent of mark cadence";
``format_steps`` renders the marks with "no total, no prefix".

The clock is replaced by a scripted one, so every value asserted is exact.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import pytest
from hypothesis import given
from hypothesis import strategies as st

from digitalkin.core.profiling import step_timer
from digitalkin.core.profiling.step_timer import StepTimer

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(10)]


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Callable[[list[int]], None]:
    """Script the readings ``perf_counter_ns`` returns, in order; reading past the script fails the test."""

    def install(readings: list[int]) -> None:
        remaining = iter(readings)
        monkeypatch.setattr(step_timer.time, "perf_counter_ns", lambda: next(remaining))

    return install


@pytest.mark.unit
class TestMarks:
    """What the marks measure."""

    def test_each_mark_is_the_delta_from_the_previous_mark_not_from_the_start(
        self, clock: Callable[[list[int]], None]
    ) -> None:
        clock([1_000_000_000, 1_001_500_000, 1_001_750_000, 1_011_750_000])
        timer = StepTimer()
        timer.mark("validate")
        timer.mark("lookup")
        timer.mark("validate")

        assert timer.format_steps() == "validate=1.50ms lookup=0.25ms validate=10.00ms"
        assert timer.total_ms() == pytest.approx(11.75, abs=1e-9)

    def test_total_stops_at_the_last_mark_while_elapsed_now_reads_the_clock(
        self, clock: Callable[[list[int]], None]
    ) -> None:
        clock([5_000_000, 7_000_000, 30_000_000, 31_000_000])
        timer = StepTimer()
        timer.mark("only")

        assert timer.total_ms() == pytest.approx(2.0, abs=1e-9)
        assert timer.elapsed_now_ms() == pytest.approx(25.0, abs=1e-9)
        assert timer.elapsed_now_ms() == pytest.approx(26.0, abs=1e-9)
        assert timer.total_ms() == pytest.approx(2.0, abs=1e-9), "reading the elapsed time is not a mark"

    def test_timer_without_marks_renders_nothing_and_totals_zero(self, clock: Callable[[list[int]], None]) -> None:
        clock([42])
        timer = StepTimer()

        assert timer.format_steps().split() == []
        assert timer.total_ms() == pytest.approx(0.0, abs=1e-12)

    def test_sub_microsecond_steps_are_rounded_to_two_decimals_not_truncated(
        self, clock: Callable[[list[int]], None]
    ) -> None:
        clock([0, 4_999, 20_998, 1_255_999])
        timer = StepTimer()
        timer.mark("tiny")
        timer.mark("small")
        timer.mark("mid")

        assert timer.format_steps() == "tiny=0.00ms small=0.02ms mid=1.24ms"


@pytest.mark.unit
class TestLogLine:
    """The single line an operator greps for."""

    def test_line_lists_the_steps_then_the_total_then_the_task_id(
        self, clock: Callable[[list[int]], None], caplog: pytest.LogCaptureFixture
    ) -> None:
        clock([0, 1_500_000, 1_750_000])
        timer = StepTimer()
        timer.mark("a")
        timer.mark("b")

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            timer.log("dispatch", task_id="task-7")

        lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("[perf]")]
        assert lines == ["[perf] dispatch: a=1.50ms b=0.25ms total=1.75ms task_id=task-7"]

    def test_line_without_a_task_id_has_no_dangling_task_id_field(
        self, clock: Callable[[list[int]], None], caplog: pytest.LogCaptureFixture
    ) -> None:
        clock([0, 2_000_000])
        timer = StepTimer()
        timer.mark("a")

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            timer.log("preload")
            timer.log("preload", task_id="")

        lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("[perf]")]
        assert lines == ["[perf] preload: a=2.00ms total=2.00ms"] * 2

    def test_logging_does_not_read_the_clock_or_consume_the_marks(
        self, clock: Callable[[list[int]], None], caplog: pytest.LogCaptureFixture
    ) -> None:
        clock([0, 1_000_000, 4_000_000])
        timer = StepTimer()
        timer.mark("a")

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            timer.log("first")
            timer.mark("b")
            timer.log("second")

        lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("[perf]")]
        assert lines == [
            "[perf] first: a=1.00ms total=1.00ms",
            "[perf] second: a=1.00ms b=3.00ms total=4.00ms",
        ]


@pytest.mark.property
class TestMarkArithmetic:
    """For any monotonic clock."""

    @given(
        start=st.integers(min_value=0, max_value=2**62),
        steps=st.lists(st.integers(min_value=0, max_value=10**12), max_size=20),
    )
    def test_step_deltas_always_add_up_to_the_total(self, start: int, steps: list[int]) -> None:
        readings = [start]
        for step in steps:
            readings.append(readings[-1] + step)
        remaining = iter(readings)
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(step_timer.time, "perf_counter_ns", lambda: next(remaining))
            timer = StepTimer()
            for index in range(len(steps)):
                timer.mark(f"s{index}")

        assert [ns for _, ns in timer._steps] == steps
        assert [name for name, _ in timer._steps] == [f"s{index}" for index in range(len(steps))]
        assert timer.total_ms() == pytest.approx(sum(steps) / 1e6, rel=1e-12, abs=1e-12)
        rendered = timer.format_steps().split()
        assert rendered == [f"s{index}={step / 1e6:.2f}ms" for index, step in enumerate(steps)]
