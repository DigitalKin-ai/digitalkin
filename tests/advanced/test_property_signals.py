"""Signal dispatch against a reference model, over generated signal sequences.

The model is written from the documented behaviour (``SharedRedisListener.dispatch_signal``: "``cancel``/``stop``
→ side channel + ``task.cancel()``; other actions → audit-only. Returns ``True`` if dispatched, ``False`` on dedup
or already-done task"; ``CLAUDE.md`` Signal Flow: "first cancel only"; ``docs/gateway_protocol.md``: "Repeated
cancels are no-ops", "the SDK's internal ``stop`` signal is a hard cancel that only records a different reason"):

- a payload identical to the last one seen for a registered task is dropped;
- ``cancel`` and ``stop`` act on the task registered under that exact id, once: the first decides the reason;
- any other action touches nothing; an id nobody registered is never cancelled.

Each example runs real tasks through the production pipeline, dispatches the generated sequence and compares
every return value, then the stream each task leaves behind.
"""

from __future__ import annotations

import asyncio
import itertools
import json
from typing import TYPE_CHECKING, Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from tests.advanced.cross_cutting_support import Pipeline, Waiter

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_core, pytest.mark.property, pytest.mark.timeout(120)]


@pytest.fixture
async def pipeline(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Pipeline]:
    async with Pipeline.open(monkeypatch, {"DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "50"}) as opened:
        yield opened


class DispatchModel:
    """What the documented rules say each signal does, kept apart from the listener under test."""

    def __init__(self, registered: list[str]) -> None:
        self.registered = set(registered)
        self.last_seen: dict[str, str] = {}
        self.cancelled_by: dict[str, str] = {}

    def dispatch(self, task: str, action: str, raw: str) -> bool:
        """Apply one signal.

        Returns:
            The value ``dispatch_signal`` must return for it.
        """
        if self.last_seen.get(task) == raw:
            return False
        if task in self.registered:
            self.last_seen[task] = raw
        if action not in {"cancel", "stop"}:
            return True
        if task not in self.registered or task in self.cancelled_by:
            return False
        self.cancelled_by[task] = action
        return True


@pytest.mark.property
class TestDispatchSequences:
    """Any sequence of signals cancels exactly the tasks the model says, for the reason of their first signal."""

    counter = itertools.count()

    @given(
        signals=st.lists(
            st.tuples(
                st.sampled_from(["a", "b", "ab", "ghost"]),
                st.sampled_from(["cancel", "stop", "start", "pause", ""]),
                st.integers(min_value=0, max_value=1),
            ),
            max_size=14,
        )
    )
    @settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    async def test_dispatch_follows_the_model(self, pipeline: Pipeline, signals: list[tuple[str, str, int]]) -> None:
        example = next(self.counter)
        # ``a`` is a prefix of ``ab``; ``ghost`` is never started.
        ids = {name: f"t{example}-{name}" for name in ("a", "b", "ab", "ghost")}
        release = asyncio.Event()
        running = {ids[name]: asyncio.Event() for name in ("a", "b", "ab")}

        async def script(context: Any) -> None:
            running[context.session.job_id].set()
            await release.wait()
            await pipeline.emit(context, "finished on its own")

        for task_id in running:
            await pipeline.run(task_id, script)
        await asyncio.gather(*(event.wait() for event in running.values()))
        model = DispatchModel(list(running))

        answers, expected = [], []
        for name, action, variant in signals:
            payload = {"action": action, "task_id": ids[name], "n": variant}
            raw = json.dumps(payload)
            expected.append(model.dispatch(ids[name], action, raw))
            answers.append(pipeline.listener.dispatch_signal(ids[name], payload, raw))

        assert answers == expected
        release.set()
        tasks = pipeline.manager.tasks
        await Waiter.until(lambda: not any(task_id in tasks for task_id in running), what="every task to end")
        for _ in range(5):
            await asyncio.sleep(0)
        streams = {task_id: pipeline.protocols(task_id) for task_id in running}
        reasons = {
            task_id: pipeline.frames[task_id][0]["root"]["reason"]
            for task_id in running
            if task_id in model.cancelled_by
        }
        assert streams == {
            task_id: ["stream.cancelled", "stream.end"]
            if task_id in model.cancelled_by
            else ["cross_cutting_out", "stream.end"]
            for task_id in running
        }
        assert reasons == {task_id: f"signal_service_{action}" for task_id, action in model.cancelled_by.items()}
        assert ids["ghost"] not in pipeline.frames
