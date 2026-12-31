"""Zero-alloc step timer for latency audit.

Instrument the dispatch hot path with named ns-resolution marks. One call
emits one debug line: ``Timings of <subject>: step1=X ms step2=Y ms ... total=Z ms``.

Usage:

    timer = StepTimer()
    timer.mark("validate")
    timer.mark("registry_lookup")
    ...
    timer.log("dispatch", task_id)
"""

from __future__ import annotations

import time

from digitalkin.logger import logger


class StepTimer:
    """Lightweight step timer. ``perf_counter_ns()`` resolution.

    Designed for the audit hot path — no allocations beyond a list of
    ``(name, ns)`` tuples. Idiomatic call:

        t = StepTimer()
        t.mark("a"); t.mark("b"); t.mark("c")
        t.log("dispatch", task_id="abc")
    """

    __slots__ = ("_last", "_steps", "_t0")

    def __init__(self) -> None:
        """Init start time."""
        now = time.perf_counter_ns()
        self._t0 = now
        self._last = now
        self._steps: list[tuple[str, int]] = []

    def mark(self, name: str) -> None:
        """Record a step with its delta from the previous mark."""
        now = time.perf_counter_ns()
        self._steps.append((name, now - self._last))
        self._last = now

    def log(self, prefix: str, task_id: str = "") -> None:
        """Emit one debug line with all step deltas + total."""
        parts = [f"{name}={ns / 1e6:.2f} ms" for name, ns in self._steps]
        total = (self._last - self._t0) / 1e6
        parts.append(f"total={total:.2f} ms")
        logger.debug("Timings of %s: %s", prefix, " ".join(parts), extra={"task_id": task_id} if task_id else None)

    def total_ms(self) -> float:
        """Total elapsed time across all marks in milliseconds.

        Returns:
            float: time elapsed in ms
        """
        return (self._last - self._t0) / 1e6

    def elapsed_now_ms(self) -> float:
        """Elapsed ms since ``__init__``, independent of mark cadence.

        Returns:
            float: time elapsed in ms at call time.
        """
        return (time.perf_counter_ns() - self._t0) / 1e6

    def format_steps(self) -> str:
        """Render recorded marks as ``name=X.XX ms ...`` (no total, no prefix).

        Returns:
            str: space-separated ``name=delta ms`` pairs.
        """
        return " ".join(f"{name}={ns / 1e6:.2f} ms" for name, ns in self._steps)
