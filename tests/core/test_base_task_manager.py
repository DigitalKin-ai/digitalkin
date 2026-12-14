"""BaseTaskManager: admission, duplicate ids, cleanup accounting, signals, cancel and shutdown.

Every test drives a real manager (``LocalTaskManager`` and, where the behaviour is shared,
``RemoteTaskManager``) with a real ``BaseModule`` subclass and the real signal path; only Redis is faked.
The slot ledger ``(free slots, free gate places, active, waiting)`` is asserted after every failure path:
a wrong release shows there and nowhere else.
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import inspect
import json
import logging
import time
from typing import TYPE_CHECKING, Any

import pytest
import pytest_asyncio

from digitalkin.core.task_manager.local_task_manager import LocalTaskManager
from digitalkin.core.task_manager.remote_task_manager import RemoteTaskManager
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.module.module import ModuleStatus
from digitalkin.modules import ToolError
from digitalkin.services.task_manager.task_manager_strategy import TaskManagerStrategy
from tests.core.task_manager_harness import Rig, SlotLedger

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.base_task_manager import BaseTaskManager

pytestmark = [pytest.mark.timeout(60), pytest.mark.comp_core]


@pytest_asyncio.fixture
async def rig(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Rig]:
    async with Rig(monkeypatch) as rig:
        yield rig


@pytest.fixture(params=[LocalTaskManager, RemoteTaskManager], ids=["local", "remote"])
def manager_cls(request: pytest.FixtureRequest) -> type[BaseTaskManager]:
    """The shared behaviour is held on both concrete managers, not on a test-only subclass."""
    return request.param


class DownTransport(TaskManagerStrategy):
    """A task's own signal transport, unreachable: every send fails."""

    async def send_signal(self, task_id: str, data: dict[str, Any]) -> dict[str, Any]:
        msg = f"signal transport down for {task_id}"
        raise ConnectionError(msg)

    async def close(self) -> None:
        """Nothing to release."""


class SlowToClose:
    """A per-task service on the module context whose close outlasts a cancel timeout (a slow channel teardown)."""

    def __init__(self) -> None:
        self.closing = asyncio.Event()
        self.release = asyncio.Event()
        self.closed = False

    async def close(self) -> None:
        self.closing.set()
        await self.release.wait()
        self.closed = True


@pytest.mark.contract
class TestDirectAdmission:
    """``MAX_QUEUED_TASKS=0``: one semaphore, a caller waits ``TASK_WAIT_TIMEOUT`` for a slot."""

    async def test_the_task_past_the_limit_is_refused_after_the_wait_and_costs_nothing(
        self, rig: Rig, manager_cls: type[BaseTaskManager]
    ) -> None:
        rig.settings(max_concurrent=2, max_queued=0, task_wait=0.05, admission=3.0, queue_slot=4.0)
        manager = rig.manager(manager_cls)
        assert manager.max_concurrent_tasks == 2
        first = await rig.spawn(manager, "first", hold=True)
        await rig.spawn(manager, "second", hold=True)
        late = rig.module("late")
        coro = late.launch()

        started = time.monotonic()
        with pytest.raises(RuntimeError) as refused:
            await manager.create_task("late", "missions:alpha", late, coro)

        assert str(refused.value) == "Maximum concurrent tasks (2) reached, waited 0.05s"
        # The wait is TASK_WAIT_TIMEOUT: neither of the two queue timeouts (3s, 4s) applies on this path.
        assert 0.045 <= time.monotonic() - started < 1.0
        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
        assert late.calls == []
        assert late.task_session is None
        assert sorted(manager.tasks_sessions) == ["first", "second"]
        assert SlotLedger.free(manager) == (0, 2, 2, 0)

        # The refusal released nothing it did not hold: exactly one more task fits once one ends.
        await rig.finish(manager, "first", first)
        await rig.spawn(manager, "third", hold=True)
        assert sorted(manager.tasks_sessions) == ["second", "third"]
        assert SlotLedger.free(manager) == (0, 2, 2, 0)

    async def test_a_waiting_caller_takes_the_slot_a_finished_task_frees(
        self, rig: Rig, manager_cls: type[BaseTaskManager]
    ) -> None:
        rig.settings(max_concurrent=1, max_queued=0, task_wait=5.0)
        manager = rig.manager(manager_cls)
        first = await rig.spawn(manager, "first", hold=True)
        second = rig.module("second")
        second.body = second.gate.wait
        waiting = asyncio.create_task(manager.create_task("second", "missions:alpha", second, second.launch()))

        await asyncio.sleep(0.02)
        assert not waiting.done()
        assert list(manager.tasks_sessions) == ["first"]

        await rig.finish(manager, "first", first)
        await asyncio.wait_for(waiting, timeout=1.0)

        assert list(manager.tasks_sessions) == ["second"]
        assert SlotLedger.free(manager) == (0, 1, 1, 0)

    async def test_a_caller_cancelled_while_it_waits_takes_no_slot(
        self, rig: Rig, manager_cls: type[BaseTaskManager]
    ) -> None:
        rig.settings(max_concurrent=1, max_queued=0, task_wait=5.0)
        manager = rig.manager(manager_cls)
        first = await rig.spawn(manager, "first", hold=True)
        late = rig.module("late")
        coro = late.launch()
        waiting = asyncio.create_task(manager.create_task("late", "missions:alpha", late, coro))
        await asyncio.sleep(0.02)
        assert not waiting.done()

        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        # Whether the refused coroutine is closed has its own test below; this one judges only the slot accounting.
        coro.close()

        assert late.calls == []
        assert late.task_session is None
        assert list(manager.tasks_sessions) == ["first"]
        assert SlotLedger.free(manager) == (0, 1, 1, 0)

        # The slot the first task frees goes to the next caller: the cancelled wait left no claim on it.
        await rig.finish(manager, "first", first)
        assert SlotLedger.free(manager) == (1, 1, 0, 0)
        await rig.spawn(manager, "next", hold=True)
        assert list(manager.tasks_sessions) == ["next"]
        assert SlotLedger.free(manager) == (0, 1, 1, 0)

    @pytest.mark.parametrize(
        "max_queued",
        [
            pytest.param(0, id="direct"),
            pytest.param(1, id="queued"),
        ],
    )
    async def test_a_caller_cancelled_while_it_waits_has_its_coroutine_closed(
        self, rig: Rig, manager_cls: type[BaseTaskManager], max_queued: int
    ) -> None:
        """``_acquire_task_slot``: ``coro`` is "the coroutine to close if admission is denied", on both paths."""
        rig.settings(max_concurrent=1, max_queued=max_queued, task_wait=5.0, queue_slot=5.0)
        manager = rig.manager(manager_cls)
        await rig.spawn(manager, "first", hold=True)
        late = rig.module("late")
        coro = late.launch()
        waiting = asyncio.create_task(manager.create_task("late", "missions:alpha", late, coro))
        await asyncio.sleep(0.02)
        assert not waiting.done()

        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting

        try:
            assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
        finally:
            coro.close()

    async def test_a_finished_task_does_not_count_against_the_limit(self, rig: Rig) -> None:
        """Tasks run one after the other through a single slot: a terminal session never holds it."""
        rig.settings(max_concurrent=1, max_queued=0, task_wait=0.05)
        manager = rig.manager(LocalTaskManager)

        for task_id in ("one", "two", "three"):
            module = await rig.spawn(manager, task_id)
            await rig.until(lambda: task_id not in manager.tasks_sessions)
            assert module.frames == [("stream.end",)]

        assert SlotLedger.free(manager) == (1, 1, 0, 0)


@pytest.mark.concurrency
class TestQueuedAdmission:
    """``MAX_QUEUED_TASKS>0``: a gate of running + queued places, then the wait for an execution slot."""

    async def test_running_queued_and_refused(self, rig: Rig, manager_cls: type[BaseTaskManager]) -> None:
        rig.settings(max_concurrent=1, max_queued=1, admission=0.05, queue_slot=5.0)
        manager = rig.manager(manager_cls)
        running = await rig.spawn(manager, "running", hold=True)
        queued = rig.module("queued")
        queued.body = queued.gate.wait
        queued_call = asyncio.create_task(manager.create_task("queued", "missions:alpha", queued, queued.launch()))
        await rig.until(lambda: SlotLedger.free(manager) == (0, 0, 1, 1))

        refused_module = rig.module("refused")
        coro = refused_module.launch()
        started = time.monotonic()
        with pytest.raises(RuntimeError) as refused:
            await manager.create_task("refused", "missions:alpha", refused_module, coro)

        assert str(refused.value) == "System at full capacity (2 tasks admitted), rejected after 0.05s"
        assert 0.045 <= time.monotonic() - started < 1.0
        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
        assert SlotLedger.free(manager) == (0, 0, 1, 1)
        assert not queued_call.done()
        assert list(manager.tasks_sessions) == ["running"]

        await rig.finish(manager, "running", running)
        await asyncio.wait_for(queued_call, timeout=1.0)
        assert list(manager.tasks_sessions) == ["queued"]
        assert SlotLedger.free(manager) == (0, 1, 1, 0)

        if "queued" in manager.tasks:
            await queued.entered.wait()
        await rig.finish(manager, "queued", queued)
        assert SlotLedger.free(manager) == (1, 2, 0, 0)

    async def test_a_queued_task_gives_its_gate_place_back_when_no_slot_comes(
        self, rig: Rig, manager_cls: type[BaseTaskManager]
    ) -> None:
        rig.settings(max_concurrent=1, max_queued=1, task_wait=4.0, admission=3.0, queue_slot=0.05)
        manager = rig.manager(manager_cls)
        await rig.spawn(manager, "running", hold=True)
        queued = rig.module("queued")
        coro = queued.launch()

        started = time.monotonic()
        with pytest.raises(RuntimeError) as gave_up:
            await manager.create_task("queued", "missions:alpha", queued, coro)

        assert str(gave_up.value) == "Queued task waited 0.05s for execution slot, giving up"
        # It got through the gate at once and waited QUEUE_SLOT_TIMEOUT for the slot, not the 3s or 4s timeouts.
        assert 0.045 <= time.monotonic() - started < 1.0
        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
        assert list(manager.tasks_sessions) == ["running"]
        assert SlotLedger.free(manager) == (0, 1, 1, 0)

    async def test_a_caller_cancelled_while_queued_leaks_no_place(
        self, rig: Rig, manager_cls: type[BaseTaskManager]
    ) -> None:
        rig.settings(max_concurrent=1, max_queued=1, admission=0.05, queue_slot=5.0)
        manager = rig.manager(manager_cls)
        running = await rig.spawn(manager, "running", hold=True)
        queued = rig.module("queued")
        coro = queued.launch()
        queued_call = asyncio.create_task(manager.create_task("queued", "missions:alpha", queued, coro))
        await rig.until(lambda: SlotLedger.free(manager) == (0, 0, 1, 1))

        queued_call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await queued_call

        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
        assert queued.task_session is None
        assert SlotLedger.free(manager) == (0, 1, 1, 0)

        # Both places are usable again: one runs after the first ends, one queues behind it.
        await rig.finish(manager, "running", running)
        await rig.spawn(manager, "next", hold=True)
        assert SlotLedger.free(manager) == (0, 1, 1, 0)

    async def test_callers_racing_for_the_gate_never_exceed_it(
        self, rig: Rig, manager_cls: type[BaseTaskManager]
    ) -> None:
        """Seven concurrent creates on 2 slots + 1 queue place: 2 run, 1 queues, 4 are refused."""
        rig.settings(max_concurrent=2, max_queued=1, admission=0.05, queue_slot=5.0)
        manager = rig.manager(manager_cls)
        modules = [rig.module(f"racer-{n}") for n in range(7)]
        for module in modules:
            module.body = module.gate.wait

        calls = [
            asyncio.create_task(manager.create_task(f"racer-{n}", "missions:alpha", module, module.launch()))
            for n, module in enumerate(modules)
        ]
        done, pending = await asyncio.wait(calls, timeout=0.5)

        refused = [call for call in done if call.exception() is not None]
        assert [type(call.exception()) for call in refused] == [RuntimeError] * 4
        assert {str(call.exception()) for call in refused} == {
            "System at full capacity (3 tasks admitted), rejected after 0.05s"
        }
        assert len(done) - len(refused) == 2
        assert len(pending) == 1
        assert len(manager.tasks_sessions) == 2
        assert SlotLedger.free(manager) == (0, 0, 2, 1)

        for call in pending:
            call.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        assert SlotLedger.free(manager) == (0, 1, 2, 0)


@pytest.mark.regression
class TestDuplicateTaskId:
    """H2: a second create with a live id is refused without touching the live task or its slot."""

    @pytest.mark.parametrize("max_queued", [0, 3], ids=["direct", "queued"])
    async def test_the_live_task_survives_and_only_the_second_admission_is_undone(
        self, rig: Rig, manager_cls: type[BaseTaskManager], max_queued: int
    ) -> None:
        rig.settings(max_concurrent=2, max_queued=max_queued)
        manager = rig.manager(manager_cls)
        await rig.spawn(manager, "other", hold=True)
        live_module = await rig.spawn(manager, "dup", hold=True)
        live_session = manager.tasks_sessions["dup"]
        live_task = manager.tasks.get("dup")
        # One slot is freed so the duplicate gets past admission and reaches the id check.
        other = manager.tasks_sessions["other"].module
        await rig.finish(manager, "other", other)
        before = SlotLedger.free(manager)
        assert before[2] == 1

        twin = rig.module("dup", mission_id="missions:beta")
        coro = twin.launch()
        with pytest.raises(ValueError, match=r"^Task dup already exists$"):
            await manager.create_task("dup", "missions:beta", twin, coro)

        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
        assert twin.calls == []
        assert twin.task_session is None
        assert manager.tasks_sessions == {"dup": live_session}
        assert live_session.module is live_module
        assert live_module.task_session is live_session
        assert live_session.mission_id == "missions:alpha"
        assert manager.tasks.get("dup") is live_task
        assert live_task is None or not live_task.done()
        assert not live_session.stream_closed
        assert live_module.frames == []
        assert SlotLedger.free(manager) == before

    async def test_the_id_is_free_again_once_its_task_is_cleaned(
        self, rig: Rig, manager_cls: type[BaseTaskManager]
    ) -> None:
        rig.settings(max_concurrent=1, max_queued=0, task_wait=0.05)
        manager = rig.manager(manager_cls)
        first = await rig.spawn(manager, "dup", hold=True)
        first_session = manager.tasks_sessions["dup"]
        await rig.finish(manager, "dup", first)

        second = await rig.spawn(manager, "dup", hold=True)

        assert manager.tasks_sessions["dup"] is not first_session
        assert manager.tasks_sessions["dup"].module is second
        assert SlotLedger.free(manager) == (0, 1, 1, 0)


@pytest.mark.concurrency
class TestConcurrentCreatesOfOneId:
    """Two callers create the same id at the same instant: the id check and the registration are one step."""

    async def test_one_create_wins_and_the_other_is_refused_holding_nothing(
        self, rig: Rig, manager_cls: type[BaseTaskManager]
    ) -> None:
        rig.settings(max_concurrent=3, max_queued=1)
        manager = rig.manager(manager_cls)
        callers = [rig.module("dup", mission_id="missions:alpha"), rig.module("dup", mission_id="missions:beta")]
        for module in callers:
            module.body = module.gate.wait
        coros = [module.launch() for module in callers]

        outcomes = await asyncio.gather(
            *[
                manager.create_task("dup", module.context.session.mission_id, module, coro)
                for module, coro in zip(callers, coros, strict=True)
            ],
            return_exceptions=True,
        )

        assert sorted(type(outcome).__name__ for outcome in outcomes) == ["NoneType", "ValueError"]
        [(winner, _)] = [(m, c) for m, c, o in zip(callers, coros, outcomes, strict=True) if o is None]
        [(loser, lost_coro, refusal)] = [
            (m, c, o) for m, c, o in zip(callers, coros, outcomes, strict=True) if o is not None
        ]
        assert str(refusal) == "Task dup already exists"
        assert inspect.getcoroutinestate(lost_coro) == inspect.CORO_CLOSED
        assert loser.task_session is None
        assert loser.calls == []
        session = manager.tasks_sessions["dup"]
        assert session.module is winner
        assert winner.task_session is session
        assert session.mission_id == winner.context.session.mission_id
        assert SlotLedger.free(manager) == (2, 3, 1, 0)

        await rig.finish(manager, "dup", winner)
        assert manager.tasks_sessions == {}
        assert SlotLedger.free(manager) == (3, 4, 0, 0)

    @pytest.mark.parametrize("max_queued", [0, 2], ids=["direct", "queued"])
    async def test_two_creates_waiting_for_admission_are_checked_once_admitted(
        self, rig: Rig, manager_cls: type[BaseTaskManager], max_queued: int
    ) -> None:
        """Both callers wait behind full slots: the id is checked after admission, so the second is still refused.

        An id check made before the wait would let both through and the second session would replace the first.
        """
        rig.settings(max_concurrent=2, max_queued=max_queued, task_wait=5.0, queue_slot=5.0)
        manager = rig.manager(manager_cls)
        blockers = [await rig.spawn(manager, f"blocker-{n}", hold=True) for n in range(2)]
        callers = [rig.module("dup", mission_id="missions:alpha"), rig.module("dup", mission_id="missions:beta")]
        for module in callers:
            module.body = module.gate.wait
        coros = [module.launch() for module in callers]
        calls = [
            asyncio.create_task(manager.create_task("dup", module.context.session.mission_id, module, coro))
            for module, coro in zip(callers, coros, strict=True)
        ]
        await asyncio.sleep(0.02)
        assert [call.done() for call in calls] == [False, False]
        assert "dup" not in manager.tasks_sessions

        for number, blocker in enumerate(blockers):
            await rig.finish(manager, f"blocker-{number}", blocker)
        outcomes = await asyncio.wait_for(asyncio.gather(*calls, return_exceptions=True), timeout=2.0)

        assert sorted(type(outcome).__name__ for outcome in outcomes) == ["NoneType", "ValueError"]
        [winner] = [m for m, o in zip(callers, outcomes, strict=True) if o is None]
        [(loser, lost_coro, refusal)] = [
            (m, c, o) for m, c, o in zip(callers, coros, outcomes, strict=True) if o is not None
        ]
        assert str(refusal) == "Task dup already exists"
        assert manager.tasks_sessions["dup"].module is winner
        assert winner.task_session is manager.tasks_sessions["dup"]
        assert loser.task_session is None
        assert loser.calls == []
        assert inspect.getcoroutinestate(lost_coro) == inspect.CORO_CLOSED
        # Only the winner holds a slot (and, queued, a gate place).
        assert SlotLedger.free(manager) == (1, 2 + max_queued - (1 if max_queued else 0), 1, 0)


@pytest.mark.lifecycle
class TestCleanupTask:
    """``_cleanup_task``: close the stream under the write lock, pop, stop the module, release once."""

    @pytest.mark.parametrize("max_queued", [0, 2], ids=["direct", "queued"])
    async def test_it_releases_exactly_what_the_task_held_and_only_once(
        self, rig: Rig, manager_cls: type[BaseTaskManager], max_queued: int
    ) -> None:
        rig.settings(max_concurrent=3, max_queued=max_queued)
        manager = rig.manager(manager_cls)
        full = SlotLedger.free(manager)
        await rig.spawn(manager, "kept", hold=True)
        gone = await rig.spawn(manager, "gone", hold=True)
        one_held = (full[0] - 1, full[1] - (1 if max_queued else 0), 1, 0)
        session = manager.tasks_sessions["gone"]

        await rig.finish(manager, "gone", gone)

        assert list(manager.tasks_sessions) == ["kept"]
        assert "gone" not in manager.tasks
        assert session.stream_closed
        assert session.module is None
        assert gone.calls[-1] == "cleanup"
        assert gone.calls.count("cleanup") == 1
        assert SlotLedger.free(manager) == one_held

        # Second and third cleanup of the same id, and one of an id that never existed: nothing moves.
        await manager._cleanup_task("gone", "missions:alpha")
        assert await manager.cancel_task("gone", "missions:alpha") is True
        await manager.cancel_task("never-created", "missions:alpha")
        assert await manager.clean_session("never-created", "missions:alpha") is False
        assert SlotLedger.free(manager) == one_held
        assert gone.calls.count("cleanup") == 1
        assert rig.signals() == []

    async def test_the_stream_closes_only_after_the_writer_in_flight(self, rig: Rig) -> None:
        """A writer holding the session write lock finishes before the stream is closed and the session popped."""
        rig.settings(max_concurrent=1)
        manager = rig.manager(RemoteTaskManager)
        await rig.spawn(manager, "writing")
        session = manager.tasks_sessions["writing"]

        await session._write_lock.acquire()
        cleanup = asyncio.create_task(manager._cleanup_task("writing", "missions:alpha"))
        await asyncio.sleep(0.02)
        assert not session.stream_closed
        assert manager.tasks_sessions == {"writing": session}
        assert SlotLedger.free(manager) == (0, 1, 1, 0)

        session._write_lock.release()
        await cleanup
        assert session.stream_closed
        assert manager.tasks_sessions == {}
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    async def test_a_cancel_landing_mid_cleanup_waits_for_it_then_is_raised(self, rig: Rig) -> None:
        """The module's cleanup hook is still running when the caller is cancelled: nothing is skipped."""
        rig.settings(max_concurrent=1, max_queued=1)
        manager = rig.manager(RemoteTaskManager)
        module = await rig.spawn(manager, "slow")
        module.cleanup_body = module.gate.wait
        session = manager.tasks_sessions["slow"]

        caller = asyncio.create_task(manager._cleanup_task("slow", "missions:alpha"))
        await module.cleaning.wait()
        caller.cancel()
        await asyncio.sleep(0.02)
        assert not caller.done()
        assert SlotLedger.free(manager) == (0, 1, 1, 0)

        module.gate.set()
        with pytest.raises(asyncio.CancelledError):
            await caller

        assert session.module is None
        assert module.status == ModuleStatus.STOPPED
        assert manager.tasks_sessions == {}
        assert SlotLedger.free(manager) == (1, 2, 0, 0)

    async def test_a_session_cleanup_that_raises_still_gives_the_slot_back(
        self, rig: Rig, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rig.settings(max_concurrent=2, max_queued=1)
        manager = rig.manager(RemoteTaskManager)
        await rig.spawn(manager, "kept")
        await rig.spawn(manager, "broken")

        async def explode() -> None:
            await asyncio.sleep(0)
            msg = "module teardown crashed"
            raise RuntimeError(msg)

        monkeypatch.setattr(manager.tasks_sessions["broken"], "cleanup", explode)

        await manager._cleanup_task("broken", "missions:alpha")

        assert list(manager.tasks_sessions) == ["kept"]
        assert SlotLedger.free(manager) == (1, 2, 1, 0)


@pytest.mark.contract
class TestSendSignal:
    """``send_signal`` publishes one ``SignalMessage`` on the target task's own channel."""

    async def test_the_message_carries_the_target_tasks_ids_and_nothing_unset(
        self, rig: Rig, manager_cls: type[BaseTaskManager]
    ) -> None:
        rig.settings(max_concurrent=3)
        manager = rig.manager(manager_cls)
        await rig.spawn(manager, "a", hold=True, setup_id="setups:a", setup_version_id="setup_versions:a-1")
        await rig.spawn(manager, "b", hold=True, setup_id="setups:b", setup_version_id="setup_versions:b-7")
        payload = {"big": 2**53 + 1, "nested": {"items": [1, "two", None]}}

        assert await manager.send_signal("b", "missions:caller", "start", payload) is True

        [(channel, raw)] = rig.bus.redis.published
        body = json.loads(raw)
        stamp = dt.datetime.fromisoformat(body.pop("timestamp"))
        assert channel == "signal_ch:b"
        assert body == {
            "task_id": "b",
            "mission_id": "missions:caller",
            "setup_id": "setups:b",
            "setup_version_id": "setup_versions:b-7",
            "action": "start",
            "payload": payload,
        }
        assert stamp.utcoffset() == dt.timedelta(0)
        assert abs((dt.datetime.now(dt.timezone.utc) - stamp).total_seconds()) < 5

    @pytest.mark.parametrize(
        ("given", "sent"),
        [("STOP", "stop"), ("Cancel", "cancel"), ("start", "start")],
    )
    async def test_the_signal_type_is_matched_by_name_whatever_its_case(self, rig: Rig, given: str, sent: str) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(RemoteTaskManager)
        await rig.spawn(manager, "a")

        assert await manager.send_signal("a", "missions:alpha", given, {}) is True

        assert [(channel, body["action"]) for channel, body in rig.signals()] == [("signal_ch:a", sent)]

    async def test_no_target_no_publish(self, rig: Rig, manager_cls: type[BaseTaskManager]) -> None:
        """An unknown id, and a config-setup session (no signal service), both answer False and send nothing."""
        rig.settings(max_concurrent=2)
        manager = rig.manager(manager_cls)
        await rig.spawn(manager, "known", hold=True)
        unwired = rig.module("unwired", signals=False)
        unwired.body = unwired.gate.wait
        await manager.create_task("unwired", "missions:alpha", unwired, unwired.launch())

        assert await manager.send_signal("unknown", "missions:alpha", "cancel", {}) is False
        assert await manager.send_signal("unwired", "missions:alpha", "cancel", {}) is False
        assert rig.signals() == []
        assert rig.bus.listener._task_refs.keys() <= {"known"}
        assert sorted(manager.tasks_sessions) == ["known", "unwired"]

    async def test_a_start_signal_is_audited_not_acted_on(self, rig: Rig) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = await rig.spawn(manager, "a", hold=True)
        session = manager.tasks_sessions["a"]
        received = rig.bus.listener._counters["received"]

        assert await manager.send_signal("a", "missions:alpha", "start", {}) is True
        await rig.until(lambda: rig.bus.listener._counters["received"] == received + 1)

        assert not manager.tasks["a"].done()
        assert not session.pending_signal_action
        assert not session.cancelled
        assert module.frames == []

    async def test_a_stop_signal_ends_the_task_as_a_hard_cancel_with_its_own_reason(self, rig: Rig) -> None:
        rig.settings(max_concurrent=2)
        manager = rig.manager(LocalTaskManager)
        bystander = await rig.spawn(manager, "bystander", hold=True)
        module = await rig.spawn(manager, "stopped", hold=True)
        session = manager.tasks_sessions["stopped"]
        task = manager.tasks["stopped"]

        assert await manager.send_signal("stopped", "missions:alpha", "stop", {}) is True
        await asyncio.wait_for(task, timeout=1.0)

        assert module.frames == [("stream.cancelled", "signal_service_stop"), ("stream.end",)]
        assert session.cancellation_reason == CancellationReason.SIGNAL_SERVICE_STOP
        assert session.status == "cancelled"
        assert list(manager.tasks_sessions) == ["bystander"]
        assert bystander.frames == []
        assert not manager.tasks["bystander"].done()


@pytest.mark.lifecycle
class TestCancelTask:
    """``cancel_task``: signal, wait, clean up; the consumer reads ``stream.cancelled`` then ``stream.end``."""

    async def test_only_the_named_task_is_cancelled_and_its_slot_freed(self, rig: Rig) -> None:
        rig.settings(max_concurrent=3, max_queued=2)
        manager = rig.manager(LocalTaskManager)
        before = await rig.spawn(manager, "before", hold=True)
        target = await rig.spawn(manager, "target", hold=True)
        after = await rig.spawn(manager, "after", hold=True)
        session = manager.tasks_sessions["target"]
        task = manager.tasks["target"]

        assert await manager.cancel_task("target", "missions:alpha", timeout=1.0) is True

        assert rig.signals() == [
            (
                "signal_ch:target",
                {
                    "task_id": "target",
                    "mission_id": "missions:alpha",
                    "setup_id": "setups:alpha",
                    "setup_version_id": "setup_versions:alpha-3",
                    "action": "cancel",
                    "payload": {},
                },
            )
        ]
        assert task.done()
        assert not task.cancelled()
        assert target.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert target.calls == ["initialize", "run", "cleanup"]
        assert target.status == ModuleStatus.STOPPED
        assert session.cancellation_reason == CancellationReason.SIGNAL_SERVICE_CANCEL
        assert session.status == "cancelled"
        assert not session.pending_signal_action
        assert session.stream_closed
        assert session.module is None

        assert sorted(manager.tasks_sessions) == ["after", "before"]
        assert manager.running_tasks == {"before", "after"}
        assert sorted(rig.bus.listener._task_refs) == ["after", "before"]
        assert before.frames == []
        assert after.frames == []
        assert SlotLedger.free(manager) == (1, 3, 2, 0)

    async def test_a_task_that_already_ended_is_not_signalled(self, rig: Rig) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = await rig.spawn(manager, "quick")
        await rig.until(lambda: "quick" not in manager.tasks)

        assert await manager.cancel_task("quick", "missions:alpha") is True

        assert rig.signals() == []
        assert module.frames == [("stream.end",)]
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    async def test_clean_session_cancels_a_running_task_and_reports_an_unknown_one(self, rig: Rig) -> None:
        rig.settings(max_concurrent=2)
        manager = rig.manager(LocalTaskManager)
        module = await rig.spawn(manager, "running", hold=True)
        task = manager.tasks["running"]

        assert await manager.clean_session("absent", "missions:alpha") is False
        assert not task.done()
        assert await manager.clean_session("running", "missions:alpha") is True

        assert task.done()
        assert module.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert manager.tasks_sessions == {}
        assert SlotLedger.free(manager) == (2, 2, 0, 0)

    async def test_clean_session_of_a_task_that_ended_but_is_still_tracked_signals_nobody(self, rig: Rig) -> None:
        """Cancelled before its first step, its cleanup held back by a writer: there is nothing left to cancel."""
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("ended")
        await module.preload()
        await manager.create_task("ended", "missions:alpha", module, module.launch())
        session = manager.tasks_sessions["ended"]
        task = manager.tasks["ended"]
        await session._write_lock.acquire()
        rig.bus.listener.dispatch_signal("ended", {"action": "cancel"}, '{"action": "cancel"}')
        await rig.until(lambda: session.stream_closed)
        assert task.cancelled()
        assert manager.tasks == {"ended": task}

        cleaning = asyncio.create_task(manager.clean_session("ended", "missions:alpha"))
        await asyncio.sleep(0.02)
        assert not cleaning.done()
        session._write_lock.release()

        assert await asyncio.wait_for(cleaning, timeout=1.0) is True
        assert rig.signals() == []
        assert module.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert manager.tasks_sessions == {}
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    async def test_cancel_all_reports_each_running_task_and_no_other(self, rig: Rig) -> None:
        rig.settings(max_concurrent=4)
        manager = rig.manager(LocalTaskManager)
        modules = {name: await rig.spawn(manager, name, hold=True) for name in ("a", "b", "c")}
        await rig.finish(manager, "b", modules["b"])

        results = await manager.cancel_all_tasks("missions:alpha", timeout=1.0)

        assert results == {"a": True, "c": True}
        assert [channel for channel, _ in rig.signals()] in (
            ["signal_ch:a", "signal_ch:c"],
            ["signal_ch:c", "signal_ch:a"],
        )
        assert modules["a"].frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert modules["b"].frames == [("stream.end",)]
        assert modules["c"].frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert manager.tasks == {}
        assert SlotLedger.free(manager) == (4, 4, 0, 0)
        assert await manager.cancel_all_tasks("missions:alpha") == {}


@pytest.mark.edge_case
class TestCancelWhenTheSignalDoesNotWork:
    """The graceful signal is the happy path; these are the paths where it is lost, refused or too early."""

    async def test_a_lost_signal_ends_the_task_by_timeout_and_says_so(self, rig: Rig) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = await rig.spawn(manager, "deaf", hold=True)
        session = manager.tasks_sessions["deaf"]
        task = manager.tasks["deaf"]
        rig.bus.redis.deliver = False

        started = time.monotonic()
        assert await manager.cancel_task("deaf", "missions:alpha", timeout=0.1) is True

        assert 0.09 <= time.monotonic() - started < 1.0
        assert task.done()
        assert SlotLedger.free(manager) == (1, 1, 0, 0)
        assert session.cancellation_reason == CancellationReason.TIMEOUT
        assert module.frames == [("stream.cancelled", "timeout"), ("stream.end",)]

    async def test_a_lost_signal_still_ends_the_task_and_frees_its_slot(self, rig: Rig) -> None:
        """What holds today on the timeout path: bounded wait, task ended, stream terminated, nothing leaked."""
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = await rig.spawn(manager, "deaf", hold=True)
        session = manager.tasks_sessions["deaf"]
        task = manager.tasks["deaf"]
        rig.bus.redis.deliver = False

        started = time.monotonic()
        assert await manager.cancel_task("deaf", "missions:alpha", timeout=0.1) is True

        assert 0.09 <= time.monotonic() - started < 1.0
        assert task.done()
        assert session.status == "cancelled"
        assert [frame[0] for frame in module.frames] == ["stream.cancelled", "stream.end"]
        assert manager.tasks_sessions == {}
        assert rig.bus.listener._task_refs == {}
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    async def test_a_task_whose_cleanup_outlasts_the_timeout_is_forced_and_reported_cancelled(self, rig: Rig) -> None:
        """The timeout expires while the task's own services are closing: the forced path still answers True.

        The task is cancelled a second time mid-cleanup, so it ends cancelled after the deadline and ``cancel_task``
        takes its timeout branch. The service is released after the first wait, within the second.
        """
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = await rig.spawn(manager, "slow-close", hold=True)
        service = SlowToClose()
        module.context.storage = service  # type: ignore[assignment]
        task = manager.tasks["slow-close"]

        call = asyncio.create_task(manager.cancel_task("slow-close", "missions:alpha", timeout=0.1))
        await asyncio.wait_for(service.closing.wait(), timeout=1.0)
        await asyncio.sleep(0.15)
        service.release.set()

        assert await asyncio.wait_for(call, timeout=2.0) is True
        assert task.done()
        assert service.closed
        assert module.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert manager.tasks_sessions == {}
        assert manager.tasks == {}
        assert rig.bus.listener._task_refs == {}
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    @pytest.mark.parametrize("entry", ["cancel_task", "clean_session"])
    async def test_a_cancel_given_no_timeout_waits_the_managers_default(self, rig: Rig, entry: str) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager, default_timeout=0.15)
        module = await rig.spawn(manager, "deaf", hold=True)
        task = manager.tasks["deaf"]
        rig.bus.redis.deliver = False

        started = time.monotonic()
        call = (
            manager.cancel_task("deaf", "missions:alpha")
            if entry == "cancel_task"
            else manager.clean_session("deaf", "missions:alpha")
        )
        assert await asyncio.wait_for(call, timeout=5.0) is True

        assert 0.14 <= time.monotonic() - started < 1.0
        assert task.done()
        assert [frame[0] for frame in module.frames] == ["stream.cancelled", "stream.end"]
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    @pytest.mark.parametrize("entry", ["cancel_all_tasks", "shutdown"])
    async def test_cancel_all_and_shutdown_wait_their_own_timeout_once_for_all_tasks(
        self, rig: Rig, entry: str
    ) -> None:
        """Three deaf tasks, a 0.2s timeout, a 5s default: the waits run side by side and last 0.2s."""
        rig.settings(max_concurrent=3)
        manager = rig.manager(LocalTaskManager, default_timeout=5.0)
        modules = [await rig.spawn(manager, name, hold=True) for name in ("a", "b", "c")]
        tasks = [manager.tasks[name] for name in ("a", "b", "c")]
        rig.bus.redis.deliver = False

        started = time.monotonic()
        if entry == "shutdown":
            await asyncio.wait_for(manager.shutdown("missions:ops", timeout=0.2), timeout=8.0)
        else:
            results = await asyncio.wait_for(manager.cancel_all_tasks("missions:ops", timeout=0.2), timeout=8.0)
            assert results == {"a": True, "b": True, "c": True}

        assert 0.19 <= time.monotonic() - started < 0.5
        assert [task.done() for task in tasks] == [True, True, True]
        for module in modules:
            assert [frame[0] for frame in module.frames] == ["stream.cancelled", "stream.end"]
        if entry == "shutdown":
            assert [module.frames[0] for module in modules] == [("stream.cancelled", "shutdown")] * 3
        assert manager.tasks_sessions == {}
        assert SlotLedger.free(manager) == (3, 3, 0, 0)

    async def test_the_answer_says_for_each_task_whether_it_was_cancelled(self, rig: Rig) -> None:
        """One task is reachable, the other's signal transport is down: only the first is reported cancelled."""
        rig.settings(max_concurrent=2)
        manager = rig.manager(LocalTaskManager)
        reachable = await rig.spawn(manager, "reachable", hold=True)
        cut_off = rig.module("cut-off")
        cut_off.context.task_manager = DownTransport()
        cut_off.body = cut_off.gate.wait
        await manager.create_task("cut-off", "missions:alpha", cut_off, cut_off.launch())
        await cut_off.entered.wait()
        tasks = dict(manager.tasks)

        try:
            results = await manager.cancel_all_tasks("missions:alpha", timeout=0.5)

            assert results["reachable"] is True
            assert results == {name: task.done() for name, task in tasks.items()}
            assert reachable.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
            assert [channel for channel, _ in rig.signals()] == ["signal_ch:reachable"]
        finally:
            cut_off.gate.set()
            await tasks["cut-off"]

    async def test_a_cancel_before_the_first_step_has_released_the_task_when_the_call_ends(self, rig: Rig) -> None:
        """The task's own finalizer runs in a backstop task: the call does not hand back before it is done."""
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("early")
        await module.preload()
        await manager.create_task("early", "missions:alpha", module, module.launch())
        rig.bus.listener.dispatch_signal("early", {"action": "cancel"}, '{"action": "cancel"}')

        # That the call raises CancelledError is a bug of its own (next test); what it leaves behind is not.
        with contextlib.suppress(asyncio.CancelledError):
            await manager.cancel_task("early", "missions:alpha", timeout=0.5)

        assert manager.tasks_sessions == {}
        assert manager.tasks == {}
        assert module.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert module.calls == ["initialize", "cleanup"]
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    @staticmethod
    def _swallowing(module: Any, seconds: float) -> None:
        """Make ``module`` swallow every cancel for ``seconds`` before it ends."""
        loop = asyncio.get_running_loop()

        async def ignore_cancels_for_a_while() -> None:
            deadline = loop.time() + seconds
            while loop.time() < deadline:
                try:
                    await asyncio.sleep(0.02)
                except asyncio.CancelledError:
                    continue

        module.body = ignore_cancels_for_a_while

    async def test_the_call_lasts_at_most_twice_the_timeout_and_abandons_a_task_that_ignores_cancellation(
        self, rig: Rig, caplog: pytest.LogCaptureFixture
    ) -> None:
        """False: still running 2 x timeout after the request, session and slot kept until its own end."""
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("stubborn")
        self._swallowing(module, 0.6)
        await manager.create_task("stubborn", "missions:alpha", module, module.launch())
        await module.entered.wait()
        task = manager.tasks["stubborn"]

        started = time.monotonic()
        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            result = await manager.cancel_task("stubborn", "missions:alpha", timeout=0.1)

        assert result is False
        assert 0.19 <= time.monotonic() - started < 0.45
        assert not task.done()
        assert "stubborn" in manager.tasks_sessions
        assert SlotLedger.free(manager)[0] == 0
        assert [
            r.getMessage()
            for r in caplog.records
            if "CANCEL-ABANDONED" in r.getMessage() and "stubborn" in r.getMessage()
        ]

        # The task's own end releases what the abandoned call left.
        await rig.until(lambda: "stubborn" not in manager.tasks_sessions)
        assert manager.tasks == {}
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    async def test_a_task_that_ends_within_the_second_wait_is_cancelled_and_released(self, rig: Rig) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("slow-to-die")
        self._swallowing(module, 0.15)
        await manager.create_task("slow-to-die", "missions:alpha", module, module.launch())
        await module.entered.wait()

        assert await manager.cancel_task("slow-to-die", "missions:alpha", timeout=0.1) is True

        assert manager.tasks_sessions == {}
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    async def test_clean_session_and_cancel_all_report_an_abandoned_task_as_not_cancelled(self, rig: Rig) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager, default_timeout=0.1)
        module = rig.module("stubborn")
        self._swallowing(module, 0.6)
        await manager.create_task("stubborn", "missions:alpha", module, module.launch())
        await module.entered.wait()

        assert await manager.clean_session("stubborn", "missions:alpha") is False
        assert await manager.cancel_all_tasks("missions:alpha", timeout=0.1) == {"stubborn": False}
        assert "stubborn" in manager.tasks_sessions

        await rig.until(lambda: "stubborn" not in manager.tasks_sessions)
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    async def test_shutdown_goes_on_past_a_task_that_ignores_cancellation(self, rig: Rig) -> None:
        """The stubborn task does not hold the shutdown: its session is cleaned and the call returns."""
        rig.settings(max_concurrent=2)
        manager = rig.manager(LocalTaskManager)
        stubborn, obedient = rig.module("stubborn"), await rig.spawn(manager, "obedient", hold=True)
        self._swallowing(stubborn, 0.8)
        await manager.create_task("stubborn", "missions:alpha", stubborn, stubborn.launch())
        await stubborn.entered.wait()

        started = time.monotonic()
        await asyncio.wait_for(manager.shutdown("missions:ops", timeout=0.1), timeout=5.0)

        assert time.monotonic() - started < 0.6
        assert [frame[0] for frame in obedient.frames] == ["stream.cancelled", "stream.end"]
        assert manager.tasks_sessions == {}

    async def test_a_signal_outage_never_leaves_a_running_task_without_its_session(self, rig: Rig) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = await rig.spawn(manager, "orphan", hold=True)
        task = manager.tasks["orphan"]
        rig.bus.redis.publish_error = ConnectionError("redis down")

        await manager.cancel_task("orphan", "missions:alpha", timeout=0.1)

        # Either the fallback cancelled the task, or the task is intact: never a live task with no session.
        assert task.done() == ("orphan" not in manager.tasks_sessions)
        assert SlotLedger.free(manager)[0] == (1 if task.done() else 0)
        assert ("stream.end",) not in module.frames or task.done()

    async def test_cancelling_a_task_that_has_not_taken_its_first_step_returns_true(self, rig: Rig) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("early")
        await module.preload()
        await manager.create_task("early", "missions:alpha", module, module.launch())
        # What the listen loop does when the cancel is already on the wire: before the task's first step.
        rig.bus.listener.dispatch_signal("early", {"action": "cancel"}, '{"action": "cancel"}')

        try:
            result = await manager.cancel_task("early", "missions:alpha", timeout=0.5)
        except asyncio.CancelledError:
            result = "CancelledError raised into the caller"

        assert result is True

    async def test_a_cancel_before_the_first_step_still_terminates_the_stream(self, rig: Rig) -> None:
        """The backstop path through the manager: the preloaded module never runs, the consumer is told."""
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("early")
        await module.preload()
        coro = module.launch()
        await manager.create_task("early", "missions:alpha", module, coro)
        session = manager.tasks_sessions["early"]

        assert rig.bus.listener.dispatch_signal("early", {"action": "cancel"}, '{"action": "cancel"}') is True
        await rig.until(lambda: "early" not in manager.tasks_sessions)

        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
        assert module.calls == ["initialize", "cleanup"]
        assert module.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert session.cancellation_reason == CancellationReason.SIGNAL_SERVICE_CANCEL
        assert session.started_at is None
        assert session.completed_at is not None
        assert manager.tasks == {}
        assert rig.bus.listener._task_refs == {}
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    async def test_a_cancel_landing_while_the_module_stops_still_terminates_the_stream(self, rig: Rig) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("stopping")
        module.cleanup_body = module.gate.wait
        await manager.create_task("stopping", "missions:alpha", module, module.launch())
        await module.cleaning.wait()

        assert await manager.cancel_task("stopping", "missions:alpha", timeout=0.5) is True

        assert module.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]

    async def test_a_cancel_landing_while_the_module_stops_leaks_nothing(self, rig: Rig) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("stopping")
        module.cleanup_body = module.gate.wait
        await manager.create_task("stopping", "missions:alpha", module, module.launch())
        await module.cleaning.wait()
        session = manager.tasks_sessions["stopping"]
        task = manager.tasks["stopping"]

        assert await manager.cancel_task("stopping", "missions:alpha", timeout=0.5) is True

        assert task.done()
        assert session.status == "cancelled"
        assert session.module is None
        assert module.calls == ["initialize", "run", "cleanup"]
        assert manager.tasks_sessions == {}
        assert rig.bus.listener._task_refs == {}
        assert SlotLedger.free(manager) == (1, 1, 0, 0)


@pytest.mark.idempotency
@pytest.mark.concurrency
class TestCancelTwice:
    """A second cancel of the same task changes nothing the consumer or the ledger can see."""

    async def test_a_second_clean_session_during_a_slow_cleanup_releases_nothing_more(self, rig: Rig) -> None:
        """The first cleanup is still stopping the module when a second caller cleans the same task.

        The session is taken out before the slow part: the second caller finds nothing to clean, the module is
        stopped once and the slot is given back once.
        """
        rig.settings(max_concurrent=2, max_queued=1)
        manager = rig.manager(RemoteTaskManager)
        kept = await rig.spawn(manager, "kept")
        slow = await rig.spawn(manager, "slow")
        slow.cleanup_body = slow.gate.wait

        first = asyncio.create_task(manager.clean_session("slow", "missions:alpha"))
        await slow.cleaning.wait()
        second = asyncio.create_task(manager.clean_session("slow", "missions:alpha"))
        await asyncio.sleep(0.01)
        assert SlotLedger.free(manager) == (0, 1, 2, 0)
        slow.gate.set()
        results = await asyncio.wait_for(asyncio.gather(first, second), timeout=2.0)

        assert results == [True, False]
        assert slow.calls == ["cleanup"]
        assert slow.status == ModuleStatus.STOPPED
        assert kept.calls == []
        assert list(manager.tasks_sessions) == ["kept"]
        assert SlotLedger.free(manager) == (1, 2, 1, 0)

    async def test_two_concurrent_cancels_emit_one_cancellation_and_release_one_slot(self, rig: Rig) -> None:
        rig.settings(max_concurrent=2, max_queued=1)
        manager = rig.manager(LocalTaskManager)
        module = await rig.spawn(manager, "twice", hold=True)
        await rig.spawn(manager, "bystander", hold=True)

        results = await asyncio.gather(
            manager.cancel_task("twice", "missions:alpha", timeout=1.0),
            manager.cancel_task("twice", "missions:alpha", timeout=1.0),
        )
        late = await manager.cancel_task("twice", "missions:alpha", timeout=1.0)

        assert results == [True, True]
        assert late is True
        assert module.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert module.calls.count("cleanup") == 1
        assert list(manager.tasks_sessions) == ["bystander"]
        assert SlotLedger.free(manager) == (1, 2, 1, 0)

    async def test_a_stop_after_a_cancel_does_not_rewrite_the_reason(self, rig: Rig) -> None:
        """The first signal wins: the listener skips a second one while the task unwinds."""
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = await rig.spawn(manager, "first-wins", hold=True)
        session = manager.tasks_sessions["first-wins"]
        task = manager.tasks["first-wins"]

        await manager.send_signal("first-wins", "missions:alpha", "cancel", {})
        await manager.send_signal("first-wins", "missions:alpha", "stop", {})
        await asyncio.wait_for(task, timeout=1.0)

        assert [body["action"] for _, body in rig.signals()] == ["cancel", "stop"]
        assert module.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert session.cancellation_reason == CancellationReason.SIGNAL_SERVICE_CANCEL


@pytest.mark.lifecycle
@pytest.mark.smoke
class TestShutdown:
    """``shutdown``: every live task ends with reason ``shutdown``, every session and slot is released."""

    async def test_running_tasks_end_as_shutdown_and_idle_sessions_are_released(self, rig: Rig) -> None:
        rig.settings(max_concurrent=4, max_queued=1)
        manager = rig.manager(LocalTaskManager)
        running = [await rig.spawn(manager, name, hold=True) for name in ("a", "b")]
        finished = await rig.spawn(manager, "finished")
        await rig.until(lambda: "finished" not in manager.tasks_sessions)
        sessions = [manager.tasks_sessions[name] for name in ("a", "b")]

        await manager.shutdown("missions:ops", timeout=1.0)

        assert manager._shutdown_event.is_set()
        for module in running:
            assert module.frames == [("stream.cancelled", "shutdown"), ("stream.end",)]
        assert [session.cancellation_reason for session in sessions] == [CancellationReason.SHUTDOWN] * 2
        assert [session.status for session in sessions] == ["cancelled", "cancelled"]
        assert finished.frames == [("stream.end",)]
        assert SlotLedger.free(manager) == (4, 5, 0, 0)
        assert manager.tasks == {}
        assert manager.tasks_sessions == {}
        assert sorted(body["task_id"] for _, body in rig.signals()) == ["a", "b"]
        assert {body["mission_id"] for _, body in rig.signals()} == {"missions:ops"}

        # A second shutdown finds nothing: no frame, no signal, no release.
        signals = len(rig.signals())
        await manager.shutdown("missions:ops", timeout=1.0)
        assert len(rig.signals()) == signals
        assert running[0].frames == [("stream.cancelled", "shutdown"), ("stream.end",)]

    async def test_a_reason_the_manager_already_set_is_not_overwritten(self, rig: Rig) -> None:
        rig.settings(max_concurrent=2)
        manager = rig.manager(LocalTaskManager)
        plain = await rig.spawn(manager, "plain", hold=True)
        timed_out = await rig.spawn(manager, "timed-out", hold=True)
        manager.tasks_sessions["timed-out"].cancellation_reason = CancellationReason.TIMEOUT

        await manager.shutdown("missions:ops", timeout=1.0)

        assert plain.frames == [("stream.cancelled", "shutdown"), ("stream.end",)]
        assert timed_out.frames == [("stream.cancelled", "timeout"), ("stream.end",)]

    @pytest.mark.parametrize("max_queued", [0, 1], ids=["direct", "queued"])
    async def test_a_create_waiting_for_a_slot_does_not_start_once_shutdown_ran(
        self, rig: Rig, max_queued: int
    ) -> None:
        rig.settings(max_concurrent=1, max_queued=max_queued, task_wait=5.0, queue_slot=5.0)
        manager = rig.manager(LocalTaskManager)
        await rig.spawn(manager, "running", hold=True)
        late = rig.module("late")
        late.body = late.gate.wait
        coro = late.launch()
        waiting = asyncio.create_task(manager.create_task("late", "missions:alpha", late, coro))
        await asyncio.sleep(0.02)
        assert not waiting.done()

        await manager.shutdown("missions:ops", timeout=1.0)
        await asyncio.wait({waiting}, timeout=1.0)
        await asyncio.sleep(0.02)

        assert late.calls == []
        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
        assert manager.running_tasks == set()
        assert manager.tasks_sessions == {}

    async def test_leaving_the_context_shuts_down_and_lets_the_error_through(self, rig: Rig) -> None:
        rig.settings(max_concurrent=2)
        manager = rig.manager(LocalTaskManager)
        modules = []

        async def use_then_fail() -> None:
            async with manager as entered:
                assert entered is manager
                modules.extend([await rig.spawn(manager, "a", hold=True), await rig.spawn(manager, "b", hold=True)])
                msg = "caller failed"
                raise LookupError(msg)

        with pytest.raises(LookupError, match="caller failed"):
            await use_then_fail()

        assert manager._shutdown_event.is_set()
        assert [module.frames for module in modules] == [[("stream.cancelled", "shutdown"), ("stream.end",)]] * 2
        assert {body["mission_id"] for _, body in rig.signals()} == {"context_manager_cleanup"}
        assert manager.tasks_sessions == {}
        assert SlotLedger.free(manager) == (2, 2, 0, 0)


@pytest.mark.unit
class TestCounters:
    """``task_count`` reads session status; ``running_tasks`` reads the asyncio tasks."""

    async def test_task_count_follows_what_each_task_is_doing(self, rig: Rig) -> None:
        """Five tracked tasks, each brought to its status by its own run; a writer holds back the three cleanups."""
        rig.settings(max_concurrent=5, max_queued=3)
        manager = rig.manager(LocalTaskManager)
        assert manager.max_concurrent_tasks == 5
        await rig.spawn(manager, "parked", hold=True)

        async def refuse() -> None:
            await asyncio.sleep(0)
            msg = "upstream refused"
            raise ToolError(msg)

        held = {}
        for name, body in (("done", None), ("refused", refuse)):
            module = rig.module(name)
            module.body = body
            await manager.create_task(name, "missions:alpha", module, module.launch())
            held[name] = manager.tasks_sessions[name]
            await held[name]._write_lock.acquire()
        await rig.spawn(manager, "cancelled", hold=True)
        held["cancelled"] = manager.tasks_sessions["cancelled"]
        await held["cancelled"]._write_lock.acquire()
        await manager.send_signal("cancelled", "missions:alpha", "cancel", {})
        await rig.until(lambda: all(session.stream_closed for session in held.values()))
        fresh = rig.module("fresh")
        await manager.create_task("fresh", "missions:alpha", fresh, fresh.launch())

        assert {name: session.status for name, session in manager.tasks_sessions.items()} == {
            "parked": "running",
            "done": "completed",
            "refused": "failed",
            "cancelled": "cancelled",
            "fresh": "pending",
        }
        assert manager.task_count == 2
        # An ended task still holds its slot until it is cleaned.
        assert SlotLedger.free(manager) == (0, 3, 5, 0)

        for session in held.values():
            session._write_lock.release()
        await rig.until(lambda: list(manager.tasks_sessions) == ["parked"])
        assert manager.task_count == 1
        assert SlotLedger.free(manager) == (4, 7, 1, 0)

    async def test_a_task_that_ended_but_is_not_cleaned_yet_is_neither_running_nor_cancelled_again(
        self, rig: Rig
    ) -> None:
        """Cancelled before its first step, its cleanup held back by a writer: done, still tracked."""
        rig.settings(max_concurrent=2)
        manager = rig.manager(LocalTaskManager)
        await rig.spawn(manager, "live", hold=True)
        module = rig.module("ended")
        await module.preload()
        await manager.create_task("ended", "missions:alpha", module, module.launch())
        session = manager.tasks_sessions["ended"]
        await session._write_lock.acquire()
        rig.bus.listener.dispatch_signal("ended", {"action": "cancel"}, '{"action": "cancel"}')
        await rig.until(lambda: session.stream_closed)
        await asyncio.sleep(0.01)

        assert sorted(manager.tasks) == ["ended", "live"]
        assert manager.tasks["ended"].done()
        assert manager.running_tasks == {"live"}
        assert manager.task_count == 1
        assert await manager.cancel_all_tasks("missions:alpha", timeout=1.0) == {"live": True}

        session._write_lock.release()
        await rig.until(lambda: not manager.tasks_sessions)
        assert module.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert SlotLedger.free(manager) == (2, 2, 0, 0)

    async def test_running_tasks_names_the_tasks_not_yet_done(self, rig: Rig) -> None:
        rig.settings(max_concurrent=3)
        manager = rig.manager(LocalTaskManager)
        modules = {name: await rig.spawn(manager, name, hold=True) for name in ("a", "b", "c")}
        assert manager.running_tasks == {"a", "b", "c"}
        assert manager.task_count == 3

        await rig.finish(manager, "b", modules["b"])

        assert manager.running_tasks == {"a", "c"}
        assert manager.task_count == 2
