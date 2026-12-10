"""A running-but-silent task writes liveness frames so the gateway idle guard does not kill it.

Contract (``docs/gateway_protocol.md``, sentinel table): ``stream.heartbeat`` means "the task is alive but
has been silent for ``DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S``"; it carries ``created_at`` and a sibling
``annotations``; "a task with an open AG-UI run beats as a ``STATE_DELTA`` on ``/run/heartbeatAt`` instead".
The runner sleeps "only the rest of the silence window, so no gap exceeds one interval".

Real module, task and job manager on fakeredis; the timings asserted are the moments Redis was written.
Paired with ``tests/integration/redis/test_heartbeat_real.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
from typing import TYPE_CHECKING, Any

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.models.module.base_types import DataModel
from digitalkin.models.module.module import ModuleStatus
from digitalkin.models.module.utility import EndOfStreamOutput
from tests.core.runner_harness import RunnerStack

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]

_INTERVAL = 0.1
# Scheduling slack of a loaded CI loop; half an interval, so "one interval early/late" is still caught.
_SLACK = 0.05


@pytest.fixture
async def stack(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RunnerStack]:
    env = {"DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S": str(_INTERVAL)}
    async with RunnerStack.open(monkeypatch, env=env) as opened:
        yield opened


def _gaps(stack: RunnerStack) -> list[float]:
    times = stack.redis.write_times
    return [later - earlier for earlier, later in itertools.pairwise(times)]


@pytest.mark.lifecycle
class TestSilenceWindow:
    """When a beat is due, and when it is not."""

    async def test_silent_task_beats_once_per_interval_until_it_ends_then_stops(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, _context: Any) -> None:
            await asyncio.sleep(_INTERVAL * 6.5)

        stack.script = script
        await stack.run("t-hb", setup.id)
        await stack.wait_task("t-hb")
        entries = await stack.redis.entries("t-hb")
        await asyncio.sleep(_INTERVAL * 3)

        beats = entries[:-1]
        assert 4 <= len(beats) <= 6
        assert [e["seq"] for e in beats] == list(range(1, len(beats) + 1))
        for beat in beats:
            assert set(beat["frame"]) == {"root", "annotations"}
            assert beat["frame"]["annotations"] == {"role": "system"}
            assert set(beat["frame"]["root"]) == {"protocol", "created_at"}
            assert beat["frame"]["root"]["protocol"] == "stream.heartbeat"
        assert entries[-1] == {"eos": True, "fields": ["eos"]}
        # Beat to beat: one interval, neither a burst nor a skipped window.
        for gap in _gaps(stack)[: len(beats) - 1]:
            assert _INTERVAL - 0.005 <= gap <= _INTERVAL + _SLACK
        # Nothing is written once the stream ended.
        assert await stack.redis.entries("t-hb") == entries

    async def test_window_restarts_at_every_output_so_a_chatty_task_never_beats(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            for index in range(12):
                await stack.emit(context, index)
                await asyncio.sleep(_INTERVAL * 0.4)

        stack.script = script
        await stack.run("t-busy", setup.id)
        await stack.wait_task("t-busy")

        assert await stack.redis.protocols("t-busy") == ["script_out"] * 12 + ["<eos>"]

    async def test_beat_is_due_one_interval_after_the_last_output_not_after_the_start(self, stack: RunnerStack) -> None:
        """Outputs at 0 and 0.3 intervals, then silence: the first beat lands one interval after the second.

        A start-anchored timer fires 0.3 intervals early; a timer that sleeps a whole interval whatever the
        silence already elapsed fires 0.7 intervals late. Both fall outside the slack.
        """
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "a")
            await asyncio.sleep(_INTERVAL * 0.3)
            await stack.emit(context, "b")
            await asyncio.sleep(_INTERVAL * 2.5)
            await stack.emit(context, "c")

        stack.script = script
        await stack.run("t-slide", setup.id)
        await stack.wait_task("t-slide")

        protocols = await stack.redis.protocols("t-slide")
        assert protocols[:3] == ["script_out", "script_out", "stream.heartbeat"]
        assert protocols[-2:] == ["script_out", "<eos>"]
        assert protocols.count("stream.heartbeat") == 2
        assert await stack.redis.seqs("t-slide") == [1, 2, 3, 4, 5]
        gaps = _gaps(stack)
        # b -> first beat: a full interval of silence, measured from b.
        assert _INTERVAL - 0.005 <= gaps[1] <= _INTERVAL + _SLACK
        assert all(gap <= _INTERVAL + _SLACK for gap in gaps[:-1]), "no gap between writes exceeds one interval"


@pytest.mark.contract
class TestAgUiRunBeats:
    """A task with an open AG-UI run beats inside the run's state instead."""

    async def test_open_run_beats_as_state_delta_on_heartbeat_at(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        runs: list[AgUiRunState] = []

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            context.agui_run = AgUiRunState(thread_id="th-1", run_id="run-1")
            runs.append(context.agui_run)
            await asyncio.sleep(_INTERVAL * 3.5)
            context.agui_run.close()

        stack.script = script
        before_ms = AgUiRunState.now_ms()
        await stack.run("t-agui", setup.id)
        await stack.wait_task("t-agui")

        entries = await stack.redis.entries("t-agui")
        beats = entries[:-1]
        assert 2 <= len(beats) <= 3
        stamps = []
        for beat in beats:
            assert beat["frame"]["root"]["protocol"] == "agui_state_delta"
            delta = beat["frame"]["root"]["event"]["delta"]
            assert [(op["op"], op["path"]) for op in delta] == [("replace", "/run/heartbeatAt")]
            stamps.append(delta[0]["value"])
        assert stamps == sorted(stamps)
        assert all(before_ms <= stamp <= AgUiRunState.now_ms() for stamp in stamps)
        # The run's own state follows the wire: a reconnecting front snapshotting it sees the last beat.
        assert runs[0].state["run"]["heartbeatAt"] == stamps[-1]
        assert "stream.heartbeat" not in await stack.redis.protocols("t-agui")

    async def test_run_closed_while_the_task_goes_on_falls_back_to_stream_heartbeat(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            context.agui_run = AgUiRunState(thread_id="th-1", run_id="run-1")
            await asyncio.sleep(_INTERVAL * 1.5)
            context.agui_run.close()
            await asyncio.sleep(_INTERVAL * 2.5)

        stack.script = script
        await stack.run("t-closed", setup.id)
        await stack.wait_task("t-closed")

        protocols = await stack.redis.protocols("t-closed")
        assert protocols[0] == "agui_state_delta"
        assert protocols[-2:] == ["stream.heartbeat", "<eos>"]
        assert protocols.index("stream.heartbeat") > max(
            i for i, name in enumerate(protocols) if name == "agui_state_delta"
        )
        assert await stack.redis.seqs("t-closed") == list(range(1, len(protocols)))


@pytest.mark.edge_case
class TestBeatEnds:
    """The beat dies with the task and never outlives or breaks it."""

    async def test_module_that_ended_its_stream_and_keeps_working_beats_no_more(self, stack: RunnerStack) -> None:
        """Nothing follows ``stream.end``: once the module ended its stream, silence is not a liveness question."""
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "result")
            await context.callbacks.send_message(DataModel[EndOfStreamOutput](root=EndOfStreamOutput()))
            await asyncio.sleep(_INTERVAL * 3.5)

        stack.script = script
        await stack.run("t-ended", setup.id)
        await stack.wait_task("t-ended")

        assert await stack.redis.protocols("t-ended") == ["script_out", "<eos>"]

    async def test_crashed_task_ends_its_stream_and_beats_no_more(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, _context: Any) -> None:
            await asyncio.sleep(_INTERVAL * 0.2)
            msg = "boom"
            raise RuntimeError(msg)

        stack.script = script
        await stack.run("t-crash", setup.id)
        await stack.wait_task("t-crash")
        await asyncio.sleep(_INTERVAL * 3)

        assert await stack.redis.protocols("t-crash") == ["<code:MODULE_FAILED>", "<eos>"]
        assert [m.status for m in stack.modules] == [ModuleStatus.FAILED]

    async def test_cancelled_task_beats_no_more_after_its_terminator(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        started = asyncio.Event()

        async def script(_input: Any, _setup: Any, _context: Any) -> None:
            started.set()
            await asyncio.sleep(30)

        stack.script = script
        await stack.run("t-cancel", setup.id)
        await started.wait()
        await asyncio.sleep(_INTERVAL * 1.5)
        assert await stack.job_manager.cancel_task("t-cancel", "missions:m1") is True
        await stack.wait_task("t-cancel")
        entries = await stack.redis.entries("t-cancel")
        await asyncio.sleep(_INTERVAL * 3)

        protocols = await stack.redis.protocols("t-cancel")
        assert protocols[0] == "stream.heartbeat"
        assert protocols[-2:] == ["stream.cancelled", "<eos>"]
        assert await stack.redis.entries("t-cancel") == entries

    async def test_failed_beat_is_logged_and_the_beat_goes_on(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        """One failed beat (a Redis blip) must not silence a long, quiet task until the idle guards kill it."""
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            stack.redis.failures["pipeline"] = RedisConnectionError("blip")
            await asyncio.sleep(_INTERVAL * 1.5)
            del stack.redis.failures["pipeline"]
            await asyncio.sleep(_INTERVAL * 3.5)
            await stack.emit(context, "still delivered")

        stack.script = script
        with caplog.at_level("WARNING"):
            await stack.run("t-blip", setup.id)
            await stack.wait_task("t-blip")

        protocols = await stack.redis.protocols("t-blip")
        assert protocols[-2:] == ["script_out", "<eos>"]
        assert protocols[:-2].count("stream.heartbeat") >= 2, protocols
        failed = [r for r in caplog.records if r.getMessage().startswith("[VALIDATE HEARTBEAT-SURVIVES-FAILED-BEAT]")]
        assert len(failed) == 1
        assert failed[0].task_id == "t-blip"  # type: ignore[attr-defined]
        assert [m.status for m in stack.modules] == [ModuleStatus.STOPPED]
        assert stack.fatals == []

    @staticmethod
    async def _run_with_failing_cleanup(stack: RunnerStack, task_id: str) -> list[dict[str, Any]]:
        """Run a task that outputs once, then whose ``cleanup()`` raises inside ``stop()``.

        Returns:
            The stream entries a few intervals after the task was gone.
        """
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "result")

        async def on_cleanup(_module: Any) -> None:  # ruff: ignore[unused-async]
            msg = "vector store close failed"
            raise OSError(msg)

        stack.script = script
        stack.on_cleanup = on_cleanup  # type: ignore[method-assign]
        await stack.run(task_id, setup.id)
        await stack.wait_task(task_id)
        await asyncio.sleep(_INTERVAL * 3)
        return await stack.redis.entries(task_id)

    async def test_beat_dies_with_the_task_even_when_the_module_never_ended_its_stream(
        self, stack: RunnerStack
    ) -> None:
        """The task's done-callback is what stops the beat: a stream left without ``stream.end`` gets no beats."""
        entries = await self._run_with_failing_cleanup(stack, "t-noend")

        assert [e["frame"]["root"]["protocol"] for e in entries if not e.get("eos")] == ["script_out"]
        assert stack.events == ["initialize", "handle", "cleanup", "context_cleanup"]

    async def test_cleanup_failure_after_a_delivered_run_still_ends_the_stream(self, stack: RunnerStack) -> None:
        """``docs/gateway_protocol.md``: ``stream.end`` is the last entry on every stream, "no exceptions"."""
        entries = await self._run_with_failing_cleanup(stack, "t-cleanup-raises")

        assert entries[-1] == {"eos": True, "fields": ["eos"]}

    async def test_refused_write_does_not_burn_a_seq(self, stack: RunnerStack) -> None:
        """Consumers read ``next.seq != prev.seq + 1`` as a trimmed stream: a write Redis refused is no entry."""
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "first")
            stack.redis.failures["pipeline"] = ResponseError("OOM command not allowed when used memory > 'maxmemory'")
            await asyncio.sleep(_INTERVAL * 1.5)
            del stack.redis.failures["pipeline"]
            await stack.emit(context, "second")

        stack.script = script
        await stack.run("t-gap", setup.id)
        await stack.wait_task("t-gap")

        assert await stack.redis.protocols("t-gap") == ["script_out", "script_out", "<eos>"]
        assert await stack.redis.seqs("t-gap") == [1, 2]

    @pytest.mark.parametrize(
        "lost_reply",
        [RedisTimeoutError("Timeout reading from socket"), RedisConnectionError("Connection reset by peer")],
        ids=["timeout-after-exec", "reset-after-exec"],
    )
    async def test_write_whose_reply_was_lost_keeps_its_seq(self, stack: RunnerStack, lost_reply: Exception) -> None:
        """The entry may have landed: reusing its seq would let a resume at that seq skip the next output."""
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "first")
            stack.redis.failures["pipeline_reply"] = lost_reply
            with contextlib.suppress(type(lost_reply)):
                await stack.emit(context, "landed")
            del stack.redis.failures["pipeline_reply"]
            await stack.emit(context, "next")

        stack.script = script
        await stack.run("t-lost-reply", setup.id)
        await stack.wait_task("t-lost-reply")

        entries = await stack.redis.entries("t-lost-reply")
        assert [(e["seq"], e["frame"]["root"]["value"]) for e in entries[:-1]] == [
            (1, "first"),
            (2, "landed"),
            (3, "next"),
        ]
        assert entries[-1] == {"eos": True, "fields": ["eos"]}
