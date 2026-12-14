"""Measurement machinery of the performance suites.

- :class:`Bench` writes machine-dependent numbers for a human to diff; they are never asserted.
- :class:`SdkMemory` counts the live blocks SDK code allocated between two points of a run.
- :class:`PytestLogCapture` takes pytest's capture handlers off the SDK logger for a measurement.
"""

from __future__ import annotations

import contextlib
import gc
import json
import logging
import os
import pathlib
import statistics
import tracemalloc
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator


class Bench:
    """Machine-dependent numbers: written to ``DIGITALKIN_AGUI_BENCH_OUT`` (JSON) when set, never asserted."""

    @staticmethod
    def save(name: str, result: dict[str, Any]) -> None:
        out = os.environ.get("DIGITALKIN_AGUI_BENCH_OUT")
        if not out:
            return
        path = pathlib.Path(out)
        data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        data[name] = result
        path.write_text(json.dumps(data, indent=2), encoding="utf-8")

    @staticmethod
    def record(name: str, samples_ns: list[int]) -> None:
        ordered = sorted(samples_ns)
        count = len(ordered)
        Bench.save(
            name,
            {
                "n": count,
                "p50_us": ordered[count // 2] / 1000,
                "p95_us": ordered[int(count * 0.95)] / 1000,
                "p99_us": ordered[int(count * 0.99)] / 1000,
                "mean_us": statistics.fmean(ordered) / 1000,
            },
        )


class SdkMemory:
    """Live blocks allocated while SDK code was on the stack, compared between two marks.

    ``tracemalloc`` sees the whole process: the test's own records, pytest, asyncio. Only blocks with a frame of
    ``src/digitalkin`` (or of an extra package such as ``agno``) in their allocation traceback are counted, so what
    the harness keeps does not read as a leak and what the SDK keeps cannot hide.

    Measured noise of the production chain, which does not grow with the work done: up to ~300 blocks and ~20 KB
    (cancelled asyncio timer handles still in the loop heap, ``created_at`` strings of the last outputs).
    """

    def __init__(self, *extra_packages: str, frames: int = 16) -> None:
        self.frames = frames
        self.filters = [
            tracemalloc.Filter(inclusive=True, filename_pattern=pattern, all_frames=True)
            for pattern in ("*/src/digitalkin/*", *(f"*/site-packages/{name}/*" for name in extra_packages))
        ]
        self.marks: list[tracemalloc.Snapshot] = []

    @contextlib.contextmanager
    def tracing(self) -> Generator[SdkMemory, None, None]:
        gc.collect()
        tracemalloc.start(self.frames)
        try:
            yield self
        finally:
            tracemalloc.stop()

    def mark(self) -> None:
        gc.collect()
        self.marks.append(tracemalloc.take_snapshot().filter_traces(self.filters))

    def growth(self, since: int = 0) -> tuple[int, int]:
        """Growth between a mark and the last one.

        Args:
            since: Index of the mark to compare the last one with; the first by default.

        Returns:
            ``(bytes, blocks)`` still live at the last mark minus those live at mark ``since``.
        """
        stats = self.marks[-1].compare_to(self.marks[since], "traceback")
        return sum(stat.size_diff for stat in stats), sum(stat.count_diff for stat in stats)


class PytestLogCapture:
    """pytest hangs its capture handlers on the SDK logger and keeps every record of a test.

    A kept ``logger.exception`` record holds its traceback, hence the frames, the module and the task session of
    the failure: in a memory measurement that reads as a leak of the SDK. Production keeps no record.

    pytest attaches the handlers again at each phase (setup, call, teardown) to every logger that does not
    propagate, so :meth:`detached` only works from inside the test body: a fixture runs in the setup phase.
    """

    @staticmethod
    @contextlib.contextmanager
    def detached() -> Generator[None, None, None]:
        sdk_logger = logging.getLogger("digitalkin")
        pytest_handlers = [h for h in sdk_logger.handlers if type(h).__module__ == "_pytest.logging"]
        for handler in pytest_handlers:
            sdk_logger.removeHandler(handler)
        try:
            yield
        finally:
            for handler in pytest_handlers:
                sdk_logger.addHandler(handler)
