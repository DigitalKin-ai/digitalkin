"""``ModuleRunner``'s tombstone windows and request terminals, against real Redis.

Contract (``CLAUDE.md`` Signal Flow, ``docs/gateway_protocol.md`` Cancelling and sentinel table):
``ModuleRunner`` checks the ``cancel:{id}`` tombstone before preload, after preload and after
``run_instance``. A cancel sent while the task is not registered with the listener yet (its
pub/sub message reached no one) still ends the task with ``stream.cancelled`` + ``stream.end``;
a task cancelled before it was scheduled never runs. A request the module cannot accept ends
with ``stream.error`` (``INPUT_VALIDATION_ERROR`` / ``SETUP_VALIDATION_ERROR``, ``fatal``) then
``stream.end``, and the module is never built; an AG-UI module first ends its run on ``RUN_ERROR``
``INPUT_INVALID`` (RUN_ERROR codes table). A runner that fails or is cancelled before the task
started still closes the stream: one ``stream.error``, one end of stream ("every stream ends with
exactly one ``stream.end``").

The user's cancel is the real ``SendSignal``; the only addition is *when* it lands, set by
wrapping the real job-manager step it must land after (or before).
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from tests.integration.redis._sdk_stack import MISSION_ID, Consumer, Knobs, RtAgUiModule, RtGate, SdkStack, Wire

if TYPE_CHECKING:
    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(30)]


class _Steps:
    """Records the job-manager steps a task reached and fires the user's cancel at one of them."""

    def __init__(self, stack: SdkStack, monkeypatch: pytest.MonkeyPatch, task_id: str) -> None:
        self.stack = stack
        self.task_id = task_id
        self.preloaded: list[str] = []
        self.scheduled: list[str] = []
        self.cancels: list[Any] = []
        real_preload = stack.job_manager.preload_instance
        real_run = stack.job_manager.run_instance
        self.cancel_after_preload = False
        self.cancel_before_run = False
        self.preload_entered = asyncio.Event()
        self.preload_gate: asyncio.Event | None = None

        async def _preload(*args: Any, **kwargs: Any) -> Any:
            self.preload_entered.set()
            if self.preload_gate is not None:
                await self.preload_gate.wait()
            built = await real_preload(*args, **kwargs)
            self.preloaded.append(kwargs["job_id"])
            if self.cancel_after_preload:
                await self.cancel_unheard()
            return built

        async def _run(**kwargs: Any) -> Any:
            if self.cancel_before_run:
                await self.cancel_unheard()
            self.scheduled.append(kwargs["job_id"])
            return await real_run(**kwargs)

        monkeypatch.setattr(stack.job_manager, "preload_instance", _preload)
        monkeypatch.setattr(stack.job_manager, "run_instance", _run)

    async def cancel_unheard(self) -> None:
        """``SendSignal(cancel)`` now, and wait until the listener has taken (and skipped) its message."""
        listener = SharedRedisListener.singleton_or_none()
        assert listener is not None
        taken = listener._counters["received"]
        self.cancels.append(await self.stack.cancel(self.task_id, mission_id=MISSION_ID))
        for _ in range(250):
            if listener._counters["received"] > taken:
                return
            await asyncio.sleep(0.01)
        msg = "the listener never took the cancel"
        raise AssertionError(msg)


def _frames(consumer: Consumer) -> list[str]:
    return [
        f"{protocol}:{data['root']['reason']}" if protocol == "stream.cancelled" else protocol
        for _, protocol, data in consumer.frames
    ]


@pytest.mark.regression
class TestCancelLandingBeforeTheTaskIsRegistered:
    """The pub/sub message found no registered task: only the tombstone can stop it."""

    async def test_a_cancel_during_preload_ends_the_task_before_it_is_scheduled(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        query = {"root": {"protocol": "rt_emit", "count": 2, "hold": True, "tail": 1}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            steps = _Steps(stack, monkeypatch, "win-preload")
            steps.cancel_after_preload = True
            await stack.run_to_end("win-preload", consumer)
            listener = SharedRedisListener.singleton_or_none()
            subscribed = listener._counters["subscribed"] if listener is not None else -1
            entries = await Wire.entries(redis_client, "win-preload")
            ttls = await Wire.ttls(redis_client)
            slots = stack.job_manager._task_manager._active_slots

        assert [r.success for r in steps.cancels] == [True]  # the task was claimed: the cancel is accepted
        assert _frames(consumer) == ["stream.start", "stream.cancelled:signal_service_cancel", "stream.end"]
        assert consumer.seqs() == [1, 2, 3]
        # Built, then dropped: never handed to the task manager nor registered with the listener.
        assert steps.preloaded == ["win-preload"]
        assert steps.scheduled == []
        assert subscribed == 0
        assert not RtGate.held.is_set()
        assert slots == 0
        assert [(seq, p) for seq, p, _ in entries] == [
            ("0", "stream.start"),
            ("1", "stream.cancelled"),
            (None, "<eos>"),
        ]
        assert Knobs.armed(ttls["task:win-preload:stream"], Knobs.FINAL)
        assert Knobs.armed(ttls["idem:win-preload"], Knobs.FINAL)

    async def test_a_cancel_between_preload_and_registration_still_cancels_the_task(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The cancel lands after the post-preload check and before the listener knows the task."""
        query = {"root": {"protocol": "rt_emit", "count": 0, "hold": True, "tail": 2}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            steps = _Steps(stack, monkeypatch, "win-run")
            steps.cancel_before_run = True
            await stack.run_to_end("win-run", consumer)
            entries = await Wire.entries(redis_client, "win-run")
            slots = stack.job_manager._task_manager._active_slots

        assert [r.success for r in steps.cancels] == [True]
        assert steps.scheduled == ["win-run"]
        assert _frames(consumer) == ["stream.start", "stream.cancelled:signal_service_cancel", "stream.end"]
        assert [p for _, p, _ in entries] == ["stream.start", "stream.cancelled", "<eos>"]
        assert slots == 0


@pytest.mark.validation
class TestRequestsTheModuleCannotAccept:
    """Rejected before the module is built: the error is in-band, then the stream ends."""

    async def test_an_invalid_run_input_ends_with_input_validation_error(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        query = {"root": {"protocol": "rt_emit", "count": "many"}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            steps = _Steps(stack, monkeypatch, "bad-input")
            await stack.run_to_end("bad-input", consumer)
            ttls = await Wire.ttls(redis_client)

        assert consumer.protocols() == ["stream.start", "stream.error", "stream.end"]
        error = consumer.frames[1][2]["root"]
        assert (error["code"], error["fatal"]) == (StreamErrorCode.INPUT_VALIDATION_ERROR.value, True)
        assert error["message"] == "input validation failed for RtInputModelUtilities: top_keys=['root']"
        assert steps.preloaded == []
        assert set(ttls) == {"task:bad-input:stream", "idem:bad-input"}
        assert Knobs.armed(ttls["idem:bad-input"], Knobs.FINAL)

    async def test_a_setup_the_module_rejects_ends_with_setup_validation_error(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        query = {"root": {"protocol": "rt_emit", "count": 2}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            stack.setup.content = {"agui": "maybe"}
            steps = _Steps(stack, monkeypatch, "bad-setup")
            await stack.run_to_end("bad-setup", consumer)
            ttls = await Wire.ttls(redis_client)

        assert consumer.protocols() == ["stream.start", "stream.error", "stream.end"]
        error = consumer.frames[1][2]["root"]
        assert (error["code"], error["fatal"]) == (StreamErrorCode.SETUP_VALIDATION_ERROR.value, True)
        assert error["message"] == "setup validation failed for setups:rt: see logs"
        assert steps.preloaded == []
        assert stack.setup.resolved == [("setups:rt", MISSION_ID)]
        assert Knobs.armed(ttls["idem:bad-setup"], Knobs.FINAL)

    async def test_an_agui_module_ends_its_run_on_input_invalid_before_the_stream_error(
        self, redis_client: RedisClient
    ) -> None:
        query = {"root": {"protocol": "rt_emit", "count": "many"}}
        async with (
            SdkStack.running(redis_client, module_class=RtAgUiModule) as stack,
            Consumer.serving(query) as consumer,
        ):
            await stack.run_to_end("bad-agui-input", consumer)
            entries = await Wire.entries(redis_client, "bad-agui-input")

        assert consumer.protocols() == ["stream.start", "agui_run_error", "stream.error", "stream.end"]
        run_error = consumer.frames[1][2]["root"]["event"]
        assert (run_error["type"], run_error["code"], run_error["message"]) == (
            "RUN_ERROR",
            "INPUT_INVALID",
            "invalid run input",
        )
        assert run_error["metadata"] == {"retryable": False}
        assert consumer.frames[2][2]["root"]["code"] == StreamErrorCode.INPUT_VALIDATION_ERROR.value
        # The RUN_ERROR is a numbered output like any other, persisted before the fatal.
        assert [(seq, p) for seq, p, _ in entries][:2] == [("0", "stream.start"), ("1", "agui_run_error")]


@pytest.mark.regression
class TestRunnerFailingBeforeTheTaskStarted:
    """Every stream ends with exactly one end of stream, also when the task never started."""

    async def test_a_task_refused_by_a_full_task_manager_ends_with_one_error_and_one_end(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The module is built, then the task manager has no slot: the built instance is stopped silently."""
        monkeypatch.setenv("DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS", "1")
        monkeypatch.setenv("DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS", "0")
        monkeypatch.setenv("DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT", "0.3")
        Knobs.reload()
        busy = {"root": {"protocol": "rt_emit", "count": 1, "hold": True}}
        async with (
            SdkStack.running(redis_client) as stack,
            Consumer.serving(busy) as first,
            Consumer.serving({"root": {"protocol": "rt_emit", "count": 2}}) as second,
        ):
            assert (await stack.start_stream("full-1", first.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            await stack.run_to_end("full-2", second)
            refused = await Wire.entries(redis_client, "full-2")
            RtGate.release.set()
            await asyncio.wait_for(first.done.wait(), 5)
            await stack.wait_idle("full-1")
            slots = stack.job_manager._task_manager._active_slots

        assert second.protocols() == ["stream.start", "stream.error", "stream.end"]
        error = second.frames[1][2]["root"]
        assert (error["code"], error["fatal"]) == (StreamErrorCode.MODULE_RUNTIME_ERROR.value, True)
        assert error["message"] == (
            "module execution failed: RuntimeError: Maximum concurrent tasks (1) reached, waited 0.3s"
        )
        # Durable stream: one error, one end of stream, nothing from the stopped instance after it.
        assert [p for _, p, _ in refused] == ["stream.start", "stream.error", "<eos>"]
        assert first.protocols() == ["stream.start", "rt_chunk", "stream.end"]
        assert slots == 0

    async def test_a_shutdown_while_the_module_is_being_built_still_closes_the_stream(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "2")
        Knobs.reload()
        query = {"root": {"protocol": "rt_emit", "count": 2}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            steps = _Steps(stack, monkeypatch, "down-early")
            steps.preload_gate = asyncio.Event()  # never set: the build is still running at shutdown
            assert (await stack.start_stream("down-early", consumer.address)).accepted is True
            await asyncio.wait_for(steps.preload_entered.wait(), 5)

            await stack.gateway.stop()
            entries = await Wire.entries(redis_client, "down-early")
            late = await stack.pull("down-early", from_seq=0)

        assert steps.preloaded == []
        assert [p for _, p, _ in entries] == ["stream.start", "stream.error", "<eos>"]
        error = entries[1][2]["root"]
        assert (error["code"], error["message"], error["fatal"]) == (
            StreamErrorCode.MODULE_RUNTIME_ERROR.value,
            "module runner cancelled before the task started",
            True,
        )
        # A reader arriving afterwards is told the task ended instead of idling out.
        assert [(seq, p) for seq, p, _ in late] == [(1, "stream.start"), (2, "stream.error"), (3, "stream.end")]
