"""ModuleRunner honours the ``cancel:{task_id}`` tombstone around task registration.

Contract (``docs/gateway_protocol.md``, "Cancelling"): a cancel published before the task registers with
``SharedRedisListener`` is lost on pub/sub, so the gateway also leaves a tombstone the runner checks before
``preload_instance``, after it, and right after ``run_instance``. Whatever the moment, the stream "ends with
``stream.cancelled`` then ``stream.end``, so a cancel is distinguishable from a normal finish", and "every
stream ends with exactly one ``stream.end``".

The tombstone is written by a second writer (the gateway's role) straight into fakeredis at the exact check
under test; module, task session, executor, job manager and servicer are the production objects.
"""

from __future__ import annotations

import asyncio
import json
import sys
from typing import TYPE_CHECKING, Any, NoReturn

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.models.module.module import ModuleStatus
from digitalkin.models.module.utility import StreamErrorOutput
from tests.core.runner_harness import RunnerStack

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]

_CANCELLED_BY_SIGNAL = {
    "annotations": {"role": "system"},
    "root": {"protocol": "stream.cancelled", "reason": "signal_service_cancel"},
}


@pytest.fixture
async def stack(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RunnerStack]:
    env = {"DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL": "127"}
    async with RunnerStack.open(monkeypatch, env=env) as opened:
        yield opened


def _tombstone(stack: RunnerStack, task_id: str) -> Callable[[], Awaitable[None]]:
    async def write() -> None:
        await stack.redis.raw.set(f"cancel:{task_id}", "missions:m1", ex=600)

    return write


def _without_created_at(frame: dict[str, Any]) -> dict[str, Any]:
    return {**frame, "root": {k: v for k, v in frame["root"].items() if k != "created_at"}}


@pytest.mark.lifecycle
class TestTombstoneBeforePreload:
    """Cancel sent before the task exists: nothing is built, the stream is closed as cancelled."""

    async def test_no_instance_is_built_and_stream_ends_cancelled_then_eos(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        setup = await stack.create_setup("s", {})
        await stack.seed_claim("t-pre")
        await _tombstone(stack, "t-pre")()

        with caplog.at_level("INFO"):
            await stack.run("t-pre", setup.id)

        # No task ever exists: the runner writes the run's end line itself.
        assert [m for m in caplog.messages if m.startswith("Task done")] == [
            "Task done: cancelled before it started (signal_service_cancel)"
        ]
        entries = await stack.redis.entries("t-pre")
        assert len(entries) == 2
        assert entries[0]["seq"] == 1
        assert _without_created_at(entries[0]["frame"]) == _CANCELLED_BY_SIGNAL
        assert entries[1] == {"eos": True, "fields": ["eos"]}
        assert stack.modules == []
        assert stack.events == []
        assert stack.fatals == []
        assert stack.redis.exists_calls == [("cancel:t-pre",)]
        assert stack.job_manager.tasks == {}
        assert stack.job_manager.tasks_sessions == {}
        assert stack.slots() == (500, 5500, 0)
        # Closed like any ended stream: both keys fall to the post-EOS TTL.
        assert await stack.redis.raw.ttl("task:t-pre:stream") == 127
        assert await stack.redis.raw.ttl("idem:t-pre") == 127

    async def test_tombstone_of_another_task_cancels_nothing(self, stack: RunnerStack) -> None:
        """``cancel:t-1`` must not be matched by ``cancel:t-10`` or ``cancel:t`` (prefix / superstring ids)."""
        setup = await stack.create_setup("s", {})
        await _tombstone(stack, "t-10")()
        await _tombstone(stack, "t")()

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "ran")

        stack.script = script
        await stack.run("t-1", setup.id)
        await stack.wait_task("t-1")

        assert await stack.redis.protocols("t-1") == ["script_out", "<eos>"]
        assert stack.redis.exists_calls == [("cancel:t-1",)] * 3
        assert stack.events == ["initialize", "handle", "cleanup", "context_cleanup"]
        assert stack.fatals == []


@pytest.mark.lifecycle
class TestTombstoneAfterPreload:
    """Cancel landing while ``initialize()`` runs: the prepared instance is stopped, never started."""

    async def test_prepared_instance_is_stopped_as_cancelled_and_released(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        setup = await stack.create_setup("s", {})
        await stack.seed_claim("t-mid")

        async def on_initialize(_module: Any, context: Any, _setup: Any) -> None:
            await stack.emit(context, "built a toolkit")
            await _tombstone(stack, "t-mid")()

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        with caplog.at_level("INFO"):
            await stack.run("t-mid", setup.id)

        assert [m for m in caplog.messages if m.startswith("Task done")] == [
            "Task done: cancelled before it started (signal_service_cancel)"
        ]
        entries = await stack.redis.entries("t-mid")
        assert [e.get("seq") for e in entries] == [1, 2, None]
        assert entries[0]["frame"]["root"]["value"] == "built a toolkit"
        assert _without_created_at(entries[1]["frame"]) == _CANCELLED_BY_SIGNAL
        assert entries[2] == {"eos": True, "fields": ["eos"]}
        # stop() (module cleanup) runs before the context is released; the trigger never ran.
        assert stack.events == ["initialize", "cleanup", "context_cleanup"]
        assert [m.status for m in stack.modules] == [ModuleStatus.STOPPED]
        assert stack.fatals == []
        assert len(stack.redis.exists_calls) == 2
        assert stack.job_manager.tasks == {}
        assert stack.job_manager.tasks_sessions == {}
        assert stack.slots() == (500, 5500, 0)
        assert await stack.redis.raw.ttl("idem:t-mid") == 127


@pytest.mark.concurrency
class TestTombstoneAfterRegistration:
    """Cancel landing between ``run_instance`` and the listener seeing the task."""

    @pytest.mark.skipif(
        sys.version_info < (3, 12),
        reason="Before 3.12 a redis-py command yields to the loop, as a real Redis round trip does: the task's first "
        "step runs before the third tombstone check and the run completes first",
    )
    async def test_task_cancelled_before_its_first_step_still_ends_cancelled(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        sessions: list[Any] = []

        async def gateway_writes_tombstone() -> None:
            sessions.append(stack.job_manager.tasks_sessions["t-post"])
            await _tombstone(stack, "t-post")()

        stack.redis.before_exists[3] = gateway_writes_tombstone
        await stack.run("t-post", setup.id)
        await stack.wait_task("t-post")

        entries = await stack.redis.entries("t-post")
        assert [e.get("seq") for e in entries] == [1, None]
        assert _without_created_at(entries[0]["frame"]) == _CANCELLED_BY_SIGNAL
        assert "handle" not in stack.events
        assert stack.events[-2:] == ["cleanup", "context_cleanup"]
        assert sessions[0].cancellation_reason == CancellationReason.SIGNAL_SERVICE_CANCEL
        assert sessions[0].status == "cancelled"
        assert stack.fatals == []
        assert stack.slots() == (500, 5500, 0)

    async def test_running_task_is_cancelled_mid_run_after_its_outputs(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        emitted = asyncio.Event()
        outcome: list[str] = []

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "one")
            await stack.emit(context, "two")
            emitted.set()
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                outcome.append("cancelled")
                raise
            outcome.append("finished")

        async def gateway_writes_tombstone() -> None:
            await emitted.wait()
            await _tombstone(stack, "t-run")()

        stack.script = script
        stack.redis.before_exists[3] = gateway_writes_tombstone
        await stack.run("t-run", setup.id)
        await stack.wait_task("t-run")

        entries = await stack.redis.entries("t-run")
        assert [e.get("seq") for e in entries] == [1, 2, 3, None]
        assert [e["frame"]["root"].get("value") for e in entries[:2]] == ["one", "two"]
        assert _without_created_at(entries[2]["frame"]) == _CANCELLED_BY_SIGNAL
        assert outcome == ["cancelled"]
        assert [m.status for m in stack.modules] == [ModuleStatus.STOPPED]
        assert stack.slots() == (500, 5500, 0)

    async def test_task_the_listener_is_already_stopping_is_not_cancelled_again(self, stack: RunnerStack) -> None:
        """A ``stop`` already delivered over pub/sub keeps its reason, and its ``stop()`` is not interrupted.

        A second ``task.cancel()`` here would land inside the module's ``stop()`` and drop
        ``stream.cancelled`` / ``stream.end``; overwriting the pending action would report the wrong cause.
        """
        setup = await stack.create_setup("s", {})
        started = asyncio.Event()
        in_cleanup = asyncio.Event()
        release_cleanup = asyncio.Event()

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "one")
            started.set()
            await asyncio.sleep(30)

        async def on_cleanup(_module: Any) -> None:
            in_cleanup.set()
            await release_cleanup.wait()

        async def listener_stops_then_gateway_writes_tombstone() -> None:
            await started.wait()
            await stack.redis.publish("signal_ch:t-dup", json.dumps({"action": "stop", "task_id": "t-dup"}))
            await in_cleanup.wait()
            await _tombstone(stack, "t-dup")()

        stack.script = script
        stack.on_cleanup = on_cleanup  # type: ignore[method-assign]
        stack.redis.before_exists[3] = listener_stops_then_gateway_writes_tombstone
        await stack.run("t-dup", setup.id)
        # Let a wrongly issued second cancel reach the task before cleanup is released.
        for _ in range(5):
            await asyncio.sleep(0)
        release_cleanup.set()
        await stack.wait_task("t-dup")

        entries = await stack.redis.entries("t-dup")
        assert await stack.redis.protocols("t-dup") == ["script_out", "stream.cancelled", "<eos>"]
        assert entries[1]["frame"]["root"]["reason"] == "signal_service_stop"
        assert [e.get("seq") for e in entries] == [1, 2, None]
        assert [m.status for m in stack.modules] == [ModuleStatus.STOPPED]
        assert stack.slots() == (500, 5500, 0)

    async def test_task_that_already_finished_is_left_alone(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "done")

        async def gateway_writes_tombstone_late() -> None:
            await stack.wait_task("t-done")
            await _tombstone(stack, "t-done")()

        stack.script = script
        stack.redis.before_exists[3] = gateway_writes_tombstone_late
        await stack.run("t-done", setup.id)

        assert await stack.redis.protocols("t-done") == ["script_out", "<eos>"]
        assert stack.fatals == []
        assert stack.slots() == (500, 5500, 0)

    async def test_tombstone_found_while_the_module_is_stopping_still_ends_the_stream(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        in_cleanup = asyncio.Event()
        release_cleanup = asyncio.Event()

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "result")

        async def on_cleanup(_module: Any) -> None:
            in_cleanup.set()
            await release_cleanup.wait()

        async def gateway_writes_tombstone() -> None:
            await in_cleanup.wait()
            await _tombstone(stack, "t-stopping")()

        stack.script = script
        stack.on_cleanup = on_cleanup  # type: ignore[method-assign]
        stack.redis.before_exists[3] = gateway_writes_tombstone
        await stack.run("t-stopping", setup.id)
        release_cleanup.set()
        await stack.wait_task("t-stopping")

        protocols = await stack.redis.protocols("t-stopping")
        assert protocols.count("<eos>") == 1
        assert protocols[0] == "script_out"
        assert protocols[-1] == "<eos>"


@pytest.mark.lifecycle
class TestLocalCancel:
    """``ModuleRunner.cancel``: the gateway stops a task nobody reads any more, without a signal."""

    async def test_running_task_is_cancelled_once_with_the_given_reason(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        emitted = asyncio.Event()
        outcome: list[str] = []

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "one")
            emitted.set()
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                outcome.append("cancelled")
                raise

        stack.script = script
        await stack.run("t-local", setup.id)
        await emitted.wait()
        session = stack.job_manager.tasks_sessions["t-local"]

        first = stack.runner.cancel("t-local", CancellationReason.GRPC_SERVICE_ERROR)
        # A signal or a second give-up arriving meanwhile is the same cancel: the reason is kept.
        second = stack.runner.cancel("t-local", CancellationReason.SIGNAL_SERVICE_CANCEL)
        await stack.wait_task("t-local")

        assert (first, second) == (True, False)
        assert outcome == ["cancelled"]
        assert session.cancellation_reason == CancellationReason.GRPC_SERVICE_ERROR
        # The stream says why it ended: a consumer reading it later sees the gateway's cancel, not a user's.
        entries = await stack.redis.entries("t-local")
        assert await stack.redis.protocols("t-local") == ["script_out", "stream.cancelled", "<eos>"]
        assert entries[1]["frame"]["root"]["reason"] == "grpc_service_error"
        assert stack.slots() == (500, 5500, 0)

    async def test_a_stream_the_gateway_ended_gets_nothing_after_its_end(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The dial-back idle guard wrote ``stream.error`` + EOS: the cancelled task's own end must not follow it."""
        setup = await stack.create_setup("s", {})
        emitted = asyncio.Event()

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "one")
            emitted.set()
            await asyncio.sleep(30)

        stack.script = script
        await stack.run("t-ended", setup.id)
        await emitted.wait()
        idle = StreamErrorOutput(code=StreamErrorCode.DIAL_BACK_IDLE_TIMEOUT, message="idle", fatal=True)
        await stack.redis.xadd("task:t-ended:stream", {"pb": idle.to_struct().SerializeToString(), "seq": "2"})
        await stack.redis.xadd("task:t-ended:stream", {"eos": b"true"})

        with caplog.at_level("INFO"):
            assert stack.runner.cancel("t-ended", CancellationReason.GRPC_SERVICE_ERROR, stream_ended=True) is True
            await stack.wait_task("t-ended")

        assert await stack.redis.protocols("t-ended") == ["script_out", "stream.error", "<eos>"]
        assert any(r.getMessage().startswith("Output dropped, the stream already ended: ") for r in caplog.records)
        assert stack.runner._ended_streams == set()
        assert stack.slots() == (500, 5500, 0)

    async def test_unknown_or_finished_task_is_left_alone(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        await stack.run("t-done", setup.id)
        await stack.wait_task("t-done")

        assert stack.runner.cancel("t-done", CancellationReason.GRPC_SERVICE_ERROR) is False
        assert stack.runner.cancel("t-never", CancellationReason.GRPC_SERVICE_ERROR) is False


@pytest.mark.chaos
class TestTombstoneCheckFailure:
    """Redis failing on the tombstone check itself."""

    async def test_redis_down_before_preload_reports_redis_unavailable_and_builds_nothing(
        self, stack: RunnerStack
    ) -> None:
        setup = await stack.create_setup("s", {})
        stack.redis.failures["exists"] = RedisConnectionError("Connection refused")

        await stack.run("t-down", setup.id)

        assert stack.fatals == [(StreamErrorCode.REDIS_UNAVAILABLE, "redis unavailable: ConnectionError")]
        assert stack.modules == []
        assert stack.slots() == (500, 5500, 0)

    async def test_redis_failing_after_preload_releases_the_instance_with_a_single_eos(
        self, stack: RunnerStack
    ) -> None:
        setup = await stack.create_setup("s", {})

        async def redis_breaks() -> None:  # ruff: ignore[unused-async]
            stack.redis.failures["exists"] = RedisConnectionError("reset by peer")

        stack.redis.before_exists[2] = redis_breaks
        await stack.run("t-flap", setup.id)

        assert stack.fatals == [(StreamErrorCode.REDIS_UNAVAILABLE, "redis unavailable: ConnectionError")]
        # The instance's own stream.end is suppressed: the fatal writer already closed the stream.
        assert await stack.redis.protocols("t-flap") == ["stream.error", "<eos>"]
        assert stack.events == ["initialize", "cleanup", "context_cleanup"]
        assert [m.status for m in stack.modules] == [ModuleStatus.STOPPED]
        assert stack.job_manager.tasks_sessions == {}
        assert stack.slots() == (500, 5500, 0)

    async def test_dropped_fatal_after_the_task_started_is_logged_redacted(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The running task ends the stream: the dropped stream.error is logged, without the credential it held."""
        setup = await stack.create_setup("s", {})

        async def upstream_fails() -> NoReturn:  # ruff: ignore[unused-async]
            msg = "upstream refused api_key=sk-live-4242424242"
            raise ValueError(msg)

        stack.redis.before_exists[3] = upstream_fails
        with caplog.at_level("WARNING"):
            await stack.run("t-late-fatal", setup.id)
            await stack.wait_task("t-late-fatal")

        dropped = [r.getMessage() for r in caplog.records if r.getMessage().startswith("Stream error not sent")]
        assert len(dropped) == 1
        assert dropped[0].startswith("Stream error not sent, the running task ends the stream: ")
        assert dropped[0].endswith(": MODULE_RUNTIME_ERROR")
        assert "Unexpected error in the runner" in caplog.messages, "the run itself goes on"
        assert "api_key=<redacted>" in caplog.text
        assert "sk-live-4242424242" not in caplog.text
        assert stack.fatals == []

    async def test_a_failure_after_the_stream_ended_without_a_task_names_no_task(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Cancelled before preload: Redis fails once the stream.end is written, and no task exists."""
        setup = await stack.create_setup("s", {})
        await _tombstone(stack, "t-ended-early")()
        stack.redis.failures["expire"] = RedisConnectionError("reset by peer")

        with caplog.at_level("WARNING"):
            await stack.run("t-ended-early", setup.id)

        assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
            ("ERROR", "Redis error in the runner: ConnectionError: reset by peer"),
            (
                "WARNING",
                "Stream error not sent, the stream already ended: REDIS_UNAVAILABLE",
            ),
        ]
        assert stack.fatals == []

    async def test_redis_failing_after_the_task_started_does_not_leave_two_terminators(
        self, stack: RunnerStack
    ) -> None:
        setup = await stack.create_setup("s", {})
        proceed = asyncio.Event()

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "one")
            await proceed.wait()
            await stack.emit(context, "two")

        async def redis_breaks() -> None:  # ruff: ignore[unused-async]
            stack.redis.failures["exists"] = RedisConnectionError("reset by peer")

        stack.script = script
        stack.redis.before_exists[3] = redis_breaks
        await stack.run("t-late-fail", setup.id)
        proceed.set()
        await stack.wait_task("t-late-fail")

        protocols = await stack.redis.protocols("t-late-fail")
        assert protocols.count("<eos>") == 1
        assert protocols[-1] == "<eos>"
