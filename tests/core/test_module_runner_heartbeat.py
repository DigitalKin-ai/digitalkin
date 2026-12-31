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
import time
from typing import TYPE_CHECKING, Any

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.models.module.base_types import DataModel
from digitalkin.models.module.module import ModuleStatus
from digitalkin.models.module.utility import EndOfStreamOutput
from tests.core.runner_harness import RunnerPipeline, RunnerStack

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
        entries = await stack.redis.entries("t-crash")
        await asyncio.sleep(_INTERVAL * 3)

        protocols = await stack.redis.protocols("t-crash")
        # A loaded machine may let a legitimate beat land before the crash.
        assert [name for name in protocols if name != "stream.heartbeat"] == ["<code:MODULE_FAILED>", "<eos>"]
        assert protocols[-1] == "<eos>"
        assert await stack.redis.entries("t-crash") == entries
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
        failed = [r for r in caplog.records if r.getMessage().startswith("Heartbeat failed; ")]
        assert len(failed) == 1
        assert failed[0].task_id == "t-blip"  # type: ignore[attr-defined]
        assert [m.status for m in stack.modules] == [ModuleStatus.STOPPED]
        assert stack.fatals == []

    async def test_a_beat_redis_refuses_is_told_without_the_refused_command(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, _context: Any) -> None:
            await stack.redis.raw.set("task:t-type:stream", "not a stream")
            await asyncio.sleep(_INTERVAL * 1.5)
            await stack.redis.raw.delete("task:t-type:stream")

        stack.script = script
        with caplog.at_level("WARNING"):
            await stack.run("t-type", setup.id)
            await stack.wait_task("t-type")

        assert "ResponseError: WRONGTYPE Operation" in caplog.text
        assert "Command #" not in caplog.text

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


class _Slow:
    """The slow phases a run goes through before its task exists, and the beats they write."""

    @staticmethod
    def setup(stack: RunnerStack, delay: float) -> None:
        """Delay every answer of the setup backend by ``delay`` seconds."""
        fetch = stack.servicer.setup.get_setup

        async def get_setup(setup_dict: dict[str, Any]) -> Any:
            await asyncio.sleep(delay)
            return await fetch(setup_dict)

        stack.servicer.setup.get_setup = get_setup  # type: ignore[method-assign]

    @staticmethod
    def beat_tasks(task_id: str) -> list[asyncio.Task[Any]]:
        return [task for task in asyncio.all_tasks() if task.get_name() == f"{task_id}_heartbeat"]


@pytest.mark.lifecycle
class TestBeatBeforeTheTask:
    """The gateway's dial-back idle guard runs from the seed: setup, preload and the slot wait beat like a silent task."""

    async def test_a_slow_setup_resolution_beats_once_per_interval_from_the_start(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        _Slow.setup(stack, _INTERVAL * 3.5)
        before_module: list[str] = []

        async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:
            before_module.extend(await stack.redis.protocols("t-slow-setup"))

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "done")

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        stack.script = script
        started = time.monotonic()
        await stack.run("t-slow-setup", setup.id)
        await stack.wait_task("t-slow-setup")

        protocols = await stack.redis.protocols("t-slow-setup")
        assert protocols[-2:] == ["script_out", "<eos>"]
        assert set(protocols[:-2]) == {"stream.heartbeat"}
        assert 3 <= len(protocols) - 2 <= 4
        assert await stack.redis.seqs("t-slow-setup") == list(range(1, len(protocols)))
        # The first beat is one interval after the run started, not after the task did.
        assert _INTERVAL - 0.005 <= stack.redis.write_times[0] - started <= _INTERVAL + _SLACK
        assert all(gap <= _INTERVAL + _SLACK for gap in _gaps(stack))
        assert before_module[:3] == ["stream.heartbeat"] * 3, "the setup was still being resolved"
        assert stack.fatals == []

    async def test_a_slow_initialize_beats_before_the_module_is_preloaded(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        while_initializing: list[str] = []

        async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:
            await asyncio.sleep(_INTERVAL * 3.5)
            while_initializing.extend(await stack.redis.protocols("t-slow-init"))

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "done")

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        stack.script = script
        await stack.run("t-slow-init", setup.id)
        await stack.wait_task("t-slow-init")

        protocols = await stack.redis.protocols("t-slow-init")
        assert protocols[-2:] == ["script_out", "<eos>"]
        assert set(protocols[:-2]) == {"stream.heartbeat"}
        assert 3 <= len(protocols) - 2 <= 4
        assert all(gap <= _INTERVAL + _SLACK for gap in _gaps(stack))
        assert while_initializing[:3] == ["stream.heartbeat"] * 3
        assert stack.events == ["initialize", "handle", "cleanup", "context_cleanup"]

    async def test_a_long_wait_for_a_task_slot_beats_with_the_module_preloaded(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT`` (600 s) outlasts the dial-back idle guard (300 s)."""
        env = {
            "DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S": str(_INTERVAL),
            "DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "1",
            "DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT": "30",
            "DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT": "30",
        }
        async with RunnerStack.open(monkeypatch, env=env) as stack:
            setup = await stack.create_setup("s", {})
            holding = asyncio.Event()
            release = asyncio.Event()

            async def script(input_data: Any, _setup: Any, context: Any) -> None:
                if input_data.text == "hold":
                    holding.set()
                    await release.wait()
                await stack.emit(context, input_data.text)

            stack.script = script
            await stack.run("t-holder", setup.id, {"root": {"protocol": "script", "text": "hold"}})
            await holding.wait()
            waiting = asyncio.create_task(
                stack.run("t-waiting", setup.id, {"root": {"protocol": "script", "text": "queued"}})
            )
            await asyncio.sleep(_INTERVAL * 3.5)
            assert not waiting.done(), "the run waits for the only slot"
            assert stack.events.count("initialize") == 2, "the waiting run's module is prepared"
            while_waiting = await stack.redis.protocols("t-waiting")
            release.set()
            await waiting
            await stack.wait_task("t-waiting")
            await stack.wait_task("t-holder")

            protocols = await stack.redis.protocols("t-waiting")
            assert protocols[-2:] == ["script_out", "<eos>"]
            assert set(protocols[:-2]) == {"stream.heartbeat"}
            assert 3 <= len(protocols) - 2 <= 4
            assert while_waiting[:3] == ["stream.heartbeat"] * 3
            assert stack.fatals == []


@pytest.mark.edge_case
class TestBeatEndsWithTheRun:
    """A run that ends without a task takes its beat with it: nothing follows its terminator, no beat task is left."""

    @staticmethod
    async def _arrange(stack: RunnerStack, exit_path: str, task_id: str) -> tuple[str, dict[str, Any] | None]:
        """Make the run beat once (1.5 intervals of setup or initialize), then leave by ``exit_path``.

        Returns:
            The setup id and the query to run with.
        """
        setup = await stack.create_setup("s", {})
        if exit_path in {"initialize-fails", "cancelled-after-preload"}:

            async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:
                await asyncio.sleep(_INTERVAL * 1.5)
                if exit_path == "initialize-fails":
                    msg = "vector store unreachable"
                    raise RuntimeError(msg)
                await stack.redis.raw.set(f"cancel:{task_id}", "missions:m1", ex=600)

            stack.on_initialize = on_initialize  # type: ignore[method-assign]
        else:
            _Slow.setup(stack, _INTERVAL * (3 if exit_path == "runner-cancelled" else 1.5))
        if exit_path == "cancelled-before-preload":
            await stack.redis.raw.set(f"cancel:{task_id}", "missions:m1", ex=600)
        if exit_path == "redis-down-at-the-tombstone-check":
            stack.redis.failures["exists"] = RedisConnectionError("Connection refused")
        if exit_path == "setup-not-found":
            return "setups:never-created", None
        if exit_path == "invalid-input":
            return setup.id, {"root": {"protocol": "other"}}
        return setup.id, None

    @pytest.mark.parametrize(
        ("exit_path", "terminators", "code"),
        [
            ("setup-not-found", ["stream.error", "<eos>"], StreamErrorCode.NOT_FOUND),
            ("invalid-input", ["stream.error", "<eos>"], StreamErrorCode.INPUT_VALIDATION_ERROR),
            ("redis-down-at-the-tombstone-check", ["stream.error", "<eos>"], StreamErrorCode.REDIS_UNAVAILABLE),
            ("initialize-fails", ["stream.error", "<eos>"], StreamErrorCode.MODULE_RUNTIME_ERROR),
            ("runner-cancelled", ["stream.error", "<eos>"], StreamErrorCode.MODULE_RUNTIME_ERROR),
            ("cancelled-before-preload", ["stream.cancelled", "<eos>"], None),
            ("cancelled-after-preload", ["stream.cancelled", "<eos>"], None),
        ],
    )
    async def test_an_early_exit_stops_the_beat_with_the_run(
        self, stack: RunnerStack, exit_path: str, terminators: list[str], code: StreamErrorCode | None
    ) -> None:
        task_id = f"t-{exit_path}"
        setup_id, query = await self._arrange(stack, exit_path, task_id)

        runner = asyncio.create_task(stack.run(task_id, setup_id, query))
        if exit_path == "runner-cancelled":
            await asyncio.sleep(_INTERVAL * 1.5)
            runner.cancel()
            with pytest.raises(asyncio.CancelledError):
                await runner
        else:
            await runner
        await asyncio.sleep(0)

        assert _Slow.beat_tasks(task_id) == [], "the beat task ends with the run"
        entries = await stack.redis.entries(task_id)
        protocols = await stack.redis.protocols(task_id)
        assert protocols[-2:] == terminators
        assert protocols[:-2], "the slow phase beat"
        assert set(protocols[:-2]) == {"stream.heartbeat"}
        assert [code for code, _ in stack.fatals] == ([] if code is None else [code])
        assert stack.job_manager.tasks == {}
        await asyncio.sleep(_INTERVAL * 3)
        assert await stack.redis.entries(task_id) == entries, "nothing is written after the terminator"

    async def test_a_slot_wait_that_times_out_stops_the_beat_before_its_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = {
            "DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S": str(_INTERVAL),
            "DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "1",
            "DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS": "0",
            "DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT": str(_INTERVAL * 2.5),
        }
        async with RunnerStack.open(monkeypatch, env=env) as stack:
            setup = await stack.create_setup("s", {})
            holding = asyncio.Event()
            release = asyncio.Event()

            async def script(_input: Any, _setup: Any, _context: Any) -> None:
                holding.set()
                await release.wait()

            stack.script = script
            await stack.run("t-holder", setup.id)
            await holding.wait()
            await stack.run("t-refused", setup.id)
            await asyncio.sleep(0)

            assert _Slow.beat_tasks("t-refused") == []
            entries = await stack.redis.entries("t-refused")
            protocols = await stack.redis.protocols("t-refused")
            assert protocols[-2:] == ["stream.error", "<eos>"]
            assert len(protocols) >= 4
            assert set(protocols[:-2]) == {"stream.heartbeat"}
            assert [code for code, _ in stack.fatals] == [StreamErrorCode.MODULE_RUNTIME_ERROR]
            await asyncio.sleep(_INTERVAL * 3)
            assert await stack.redis.entries("t-refused") == entries
            release.set()
            await stack.wait_task("t-holder")

    async def test_a_cancel_while_the_last_beat_writes_still_stops_the_beat_and_the_module(
        self, stack: RunnerStack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The runner leaves (cancel seen after preload) while a beat holds the write lock, and is cancelled then."""
        task_id = "t-cancel-in-beat"
        setup = await stack.create_setup("s", {})

        async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:
            # The tombstone first, so the beat landing during initialize is the write that blocks.
            await stack.redis.raw.set(f"cancel:{task_id}", "missions:m1", ex=600)
            await asyncio.sleep(_INTERVAL * 1.5)

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        beat_in_flight = asyncio.Event()
        state = {"blocked": False}
        execute = RunnerPipeline.execute

        async def blocking_execute(pipe: RunnerPipeline) -> list[Any]:
            if not state["blocked"] and await stack.redis.raw.exists(f"cancel:{task_id}"):
                state["blocked"] = True
                beat_in_flight.set()
                await asyncio.Event().wait()
            return await execute(pipe)

        monkeypatch.setattr(RunnerPipeline, "execute", blocking_execute)
        runner = asyncio.create_task(stack.run(task_id, setup.id))
        await beat_in_flight.wait()
        await asyncio.sleep(_INTERVAL)
        assert not runner.done(), "the runner waits for the beat write in its finally"
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await runner
        await asyncio.sleep(0)

        assert _Slow.beat_tasks(task_id) == []
        assert "context_cleanup" in stack.events, "the preloaded module is stopped"
        entries = await stack.redis.entries(task_id)
        assert (await stack.redis.protocols(task_id))[-2:] == ["stream.cancelled", "<eos>"]
        await asyncio.sleep(_INTERVAL * 3)
        assert await stack.redis.entries(task_id) == entries, "nothing is written after the terminator"

    async def test_the_beat_handed_to_the_task_is_not_stopped_by_the_runner_returning(self, stack: RunnerStack) -> None:
        """Once the task exists the runner returns at once; the task's done-callback is what ends the beat."""
        setup = await stack.create_setup("s", {})
        release = asyncio.Event()

        async def script(_input: Any, _setup: Any, _context: Any) -> None:
            await release.wait()

        stack.script = script
        await stack.run("t-handed", setup.id)
        await asyncio.sleep(_INTERVAL * 2.5)
        assert len(_Slow.beat_tasks("t-handed")) == 1
        release.set()
        await stack.wait_task("t-handed")
        await asyncio.sleep(_INTERVAL * 0.1)

        assert _Slow.beat_tasks("t-handed") == []
        protocols = await stack.redis.protocols("t-handed")
        assert protocols[-1] == "<eos>"
        assert len(protocols) >= 3
        assert set(protocols[:-1]) == {"stream.heartbeat"}
