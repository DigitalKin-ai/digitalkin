"""SingleJobManager.stop(): running tasks are cancelled as ``shutdown``, slots freed, listener released.

Contract (``CLAUDE.md``): ``stop()`` cancels live tasks (reason ``shutdown``) and releases the Redis
listener; a cancelled task's stream ends with ``stream.cancelled`` carrying the cause, then ``stream.end``.
``SharedRedisListener`` is refcounted per Redis URL: it closes when its last holder releases it.

Real tasks run a real module; the listener subscribes on fakeredis.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest

from digitalkin.core.job_manager.single_job_manager import SingleJobManager
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.module.module import ModuleStatus
from digitalkin.models.services.services import ServicesMode
from tests.core.runner_harness import RunnerStack

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]


@pytest.fixture
async def stack(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RunnerStack]:
    async with RunnerStack.open(monkeypatch) as opened:
        yield opened


@pytest.mark.lifecycle
class TestStopCancelsTasks:
    """Every live task ends as cancelled by the shutdown, with a closed stream."""

    async def test_running_and_not_yet_started_tasks_all_end_cancelled_with_reason_shutdown(
        self, stack: RunnerStack
    ) -> None:
        setup = await stack.create_setup("s", {})
        running = asyncio.Event()
        outcomes: list[str] = []

        async def script(input_data: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, input_data.text)
            running.set()
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                outcomes.append(input_data.text)
                raise

        stack.script = script
        await stack.run("t-running", setup.id, {"root": {"protocol": "script", "text": "running"}})
        await running.wait()
        sessions = [stack.job_manager.tasks_sessions["t-running"]]
        # Scheduled an instant before the shutdown: its coroutine has not taken a step yet.
        await stack.run("t-fresh", setup.id, {"root": {"protocol": "script", "text": "fresh"}})
        sessions.append(stack.job_manager.tasks_sessions["t-fresh"])
        assert stack.job_manager._task_manager._active_slots == 2
        listener = SharedRedisListener.singleton_or_none()
        assert listener is not None

        await stack.job_manager.stop()

        for task_id in ("t-running", "t-fresh"):
            entries = await stack.redis.entries(task_id)
            assert entries[-1] == {"eos": True, "fields": ["eos"]}
            cancelled = entries[-2]["frame"]
            assert cancelled["root"]["protocol"] == "stream.cancelled"
            assert cancelled["root"]["reason"] == "shutdown"
            assert cancelled["annotations"] == {"role": "system"}
            assert [e["seq"] for e in entries[:-1]] == list(range(1, len(entries)))
        assert await stack.redis.protocols("t-running") == ["script_out", "stream.cancelled", "<eos>"]
        assert "running" in outcomes
        assert [s.cancellation_reason for s in sessions] == [CancellationReason.SHUTDOWN, CancellationReason.SHUTDOWN]
        assert [s.status for s in sessions] == ["cancelled", "cancelled"]
        assert [m.status for m in stack.modules] == [ModuleStatus.STOPPED, ModuleStatus.STOPPED]
        assert stack.events.count("cleanup") == 2
        assert stack.events.count("context_cleanup") == 2
        assert stack.job_manager.tasks_sessions == {}
        assert stack.job_manager.tasks == {}
        assert stack.slots() == (500, 5500, 0)
        assert SharedRedisListener._instances == {}
        assert listener._listen_task is None
        assert listener._task_refs == {}

    async def test_task_that_finished_before_stop_is_not_reported_cancelled(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "done")

        stack.script = script
        await stack.run("t-done", setup.id)
        await stack.wait_task("t-done")

        await stack.job_manager.stop()

        assert await stack.redis.protocols("t-done") == ["script_out", "<eos>"]
        assert SharedRedisListener._instances == {}


@pytest.mark.lifecycle
class TestSignalsThroughTheManager:
    """``send_signal`` / ``cancel_task`` reach the task over Redis pub/sub and report whether they could."""

    @pytest.mark.parametrize(
        ("action", "reason"),
        [("cancel", CancellationReason.SIGNAL_SERVICE_CANCEL), ("stop", CancellationReason.SIGNAL_SERVICE_STOP)],
    )
    async def test_signal_to_a_running_task_ends_it_with_the_signal_as_cause(
        self, stack: RunnerStack, action: str, reason: CancellationReason
    ) -> None:
        setup = await stack.create_setup("s", {})
        running = asyncio.Event()

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "working")
            running.set()
            await asyncio.sleep(30)

        stack.script = script
        await stack.run("t-sig", setup.id)
        await stack.run("t-bystander", setup.id)
        await running.wait()
        session = stack.job_manager.tasks_sessions["t-sig"]

        assert await stack.job_manager.send_signal("t-sig", "missions:m1", action, {}) is True
        await stack.wait_task("t-sig")

        entries = await stack.redis.entries("t-sig")
        assert await stack.redis.protocols("t-sig") == ["script_out", "stream.cancelled", "<eos>"]
        assert entries[1]["frame"]["root"]["reason"] == reason.value
        assert session.cancellation_reason == reason
        assert "t-bystander" in stack.job_manager.tasks_sessions, "a signal reaches its own task only"

    async def test_signal_with_no_task_to_reach_reports_false_and_publishes_nothing(self, stack: RunnerStack) -> None:
        peer = stack.redis.pubsub()
        await peer.psubscribe("signal_ch:*")
        config_job = await stack.job_manager.create_config_setup_instance_job(
            await stack.module_class.create_setup_model({}, config_fields=True), "m", "s", "v"
        )

        assert await stack.job_manager.send_signal("t-never", "missions:m1", "cancel", {}) is False
        # A config-setup job has no signal channel: it is not a task.
        assert await stack.job_manager.send_signal(config_job, "m", "cancel", {}) is False

        assert await peer.get_message(ignore_subscribe_messages=True, timeout=0.05) is None
        await peer.aclose()
        assert list(stack.job_manager._config_sessions) == [config_job]

    async def test_cancel_task_ends_the_task_cancelled_and_frees_its_slot(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        running = asyncio.Event()

        async def script(_input: Any, _setup: Any, _context: Any) -> None:
            running.set()
            await asyncio.sleep(30)

        stack.script = script
        await stack.run("t-cancel", setup.id)
        await running.wait()

        assert await stack.job_manager.cancel_task("t-cancel", "missions:m1") is True
        await stack.wait_task("t-cancel")

        assert await stack.redis.protocols("t-cancel") == ["stream.cancelled", "<eos>"]
        assert stack.slots() == (500, 5500, 0)

    async def test_shutdown_timeout_cuts_a_slow_drain_short(self, stack: RunnerStack) -> None:
        """``shutdown(mission_id, timeout)``: a module still draining when the timeout expires is cancelled again."""
        setup = await stack.create_setup("s", {})
        running = asyncio.Event()
        drained: list[str] = []

        async def script(_input: Any, _setup: Any, _context: Any) -> None:
            running.set()
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                drained.append("started")
                await asyncio.sleep(3)
                drained.append("finished")
                raise

        stack.script = script
        await stack.run("t-drain", setup.id)
        await running.wait()
        session = stack.job_manager.tasks_sessions["t-drain"]
        loop = asyncio.get_running_loop()

        started = loop.time()
        await stack.job_manager.shutdown("missions:m1", grace_period=0.2)
        elapsed = loop.time() - started
        await stack.wait_task("t-drain")

        assert drained == ["started"], "the drain was cut short, not waited out"
        assert 0.2 <= elapsed < 1.5
        assert session.cancellation_reason == CancellationReason.SHUTDOWN
        entries = await stack.redis.entries("t-drain")
        assert await stack.redis.protocols("t-drain") == ["stream.cancelled", "<eos>"]
        assert entries[0]["frame"]["root"]["reason"] == CancellationReason.SHUTDOWN.value
        assert stack.slots() == (500, 5500, 0)


@pytest.mark.edge_case
class TestListenerRelease:
    """The listener reference is given back exactly once, whatever the shutdown did."""

    async def test_listener_is_released_even_when_the_shutdown_raises(
        self, stack: RunnerStack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        listener = SharedRedisListener.singleton_or_none()
        assert listener is not None

        async def shutdown(_mission_id: str, _timeout: float = 30.0) -> None:  # ruff: ignore[unused-async]
            msg = "cancel fan-out failed"
            raise RuntimeError(msg)

        monkeypatch.setattr(stack.job_manager._task_manager, "shutdown", shutdown)

        with pytest.raises(RuntimeError, match="cancel fan-out failed"):
            await stack.job_manager.stop()

        assert SharedRedisListener._instances == {}
        assert listener._listen_task is None

    async def test_listener_shared_by_two_managers_outlives_the_first_stop(self, stack: RunnerStack) -> None:
        """Releasing is not closing: the other manager's tasks must keep receiving signals."""
        listener = SharedRedisListener.singleton_or_none()
        assert listener is not None
        other = SingleJobManager(stack.module_class, ServicesMode.LOCAL, redis_client=stack.redis)  # type: ignore[arg-type]
        assert SharedRedisListener.singleton_or_none() is listener

        await other.stop()

        assert SharedRedisListener._instances == {"default": listener}
        assert listener._listen_task is not None
        assert not listener._listen_task.done()

        setup = await stack.create_setup("s", {})
        started = asyncio.Event()

        async def script(_input: Any, _setup: Any, _context: Any) -> None:
            started.set()
            await asyncio.sleep(30)

        stack.script = script
        await stack.run("t-live", setup.id)
        await started.wait()
        assert "t-live" in listener._task_refs, "the surviving manager's task is still reachable by signals"

        await stack.job_manager.stop()

        assert SharedRedisListener._instances == {}
        assert listener._listen_task is None
        assert await stack.redis.protocols("t-live") == ["stream.cancelled", "<eos>"]

    async def test_second_stop_is_a_noop(self, stack: RunnerStack) -> None:
        await stack.job_manager.stop()
        await stack.job_manager.stop()

        assert SharedRedisListener._instances == {}
        assert stack.slots() == (500, 5500, 0)
