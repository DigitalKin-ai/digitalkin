"""StreamRegistry: process-local capacity, session lookup, supervision of fire-and-forget tasks, shutdown."""

from __future__ import annotations

import asyncio
import logging

import pytest

from digitalkin.grpc_servers.stream_registry import StreamRegistry
from digitalkin.grpc_servers.stream_session import StreamSession

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(15)]


class _Park:
    """Coroutines for monitored tasks."""

    @staticmethod
    async def forever(started: asyncio.Event) -> None:
        started.set()
        await asyncio.Event().wait()

    @staticmethod
    async def fail(error: BaseException) -> None:
        await asyncio.sleep(0)
        raise error

    @staticmethod
    async def done(result: str = "done") -> str:
        await asyncio.sleep(0)
        return result

    @staticmethod
    async def until_reaped(registry: StreamRegistry, task_id: str) -> None:
        for _ in range(100):
            if registry.get(task_id) is None:
                return
            await asyncio.sleep(0.01)


@pytest.mark.edge_case
class TestCapacity:
    async def test_the_registration_that_would_exceed_max_streams_is_refused_and_evicts_nobody(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """H3: at capacity the newcomer is rejected; the oldest and the least recently read stay."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "3")
        registry = StreamRegistry()
        sessions = [StreamSession(task_id=f"cap-{n}") for n in range(3)]

        admitted = [await registry.register(session) for session in sessions]
        # Reading two of them leaves cap-1 the least recently used.
        registry.get("cap-0")
        registry.get("cap-2")
        refused = await registry.register(StreamSession(task_id="cap-3"))

        assert admitted == [True, True, True]
        assert refused is False
        assert registry.active_count == 3
        assert [registry.get(f"cap-{n}") for n in range(4)] == [*sessions, None]
        assert [session._stop_event.is_set() for session in sessions] == [False, False, False]

    async def test_at_capacity_a_second_session_of_a_registered_task_is_refused_and_the_live_one_kept(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``register`` answers False at capacity, whatever the task: it never swaps out a live session."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "2")
        registry = StreamRegistry()
        live, other = StreamSession(task_id="dup-a"), StreamSession(task_id="dup-b")
        await registry.register(live)
        await registry.register(other)

        refused = await registry.register(StreamSession(task_id="dup-a"))

        assert refused is False
        assert registry.get("dup-a") is live
        assert registry.active_count == 2
        assert live._stop_event.is_set() is False

    async def test_unregistering_any_session_frees_exactly_one_slot(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "2")
        registry = StreamRegistry()
        first, second = StreamSession(task_id="slot-a"), StreamSession(task_id="slot-b")
        await registry.register(first)
        await registry.register(second)

        removed = await registry.unregister("slot-b")
        missing = await registry.unregister("slot-b")
        admitted = [await registry.register(StreamSession(task_id=f"slot-{name}")) for name in ("c", "d")]

        assert removed is second
        assert missing is None
        assert admitted == [True, False]
        assert registry.get("slot-a") is first
        # Unregistering hands the session back untouched: tearing it down is the caller's decision.
        assert second._stop_event.is_set() is False


@pytest.mark.unit
class TestLookup:
    async def test_lookup_is_by_exact_task_id(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "10")
        registry = StreamRegistry()
        sessions = {task_id: StreamSession(task_id=task_id) for task_id in ("run", "run:1", "run:10", "Run")}
        for session in sessions.values():
            await registry.register(session)

        assert {task_id: registry.get(task_id) for task_id in sessions} == sessions
        assert registry.get("run:") is None
        assert registry.get("") is None
        assert await registry.unregister("run:1") is sessions["run:1"]
        assert registry.get("run:1") is None
        assert registry.get("run:10") is sessions["run:10"]


@pytest.mark.concurrency
class TestTaskSupervision:
    async def test_a_monitored_task_is_held_until_done_then_forgotten(self) -> None:
        registry = StreamRegistry()
        started = asyncio.Event()
        task = asyncio.create_task(_Park.forever(started), name="module_runner_held")

        registry.monitor_task(task)
        await started.wait()
        held_while_running = task in registry._monitored_tasks
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.sleep(0)

        assert held_while_running is True
        assert registry._monitored_tasks == set()

    async def test_an_unhandled_exception_is_logged_once_with_the_task_name_and_the_error(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        registry = StreamRegistry()

        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            task = asyncio.create_task(_Park.fail(LookupError("setup vanished")), name="module_runner_boom")
            registry.monitor_task(task)
            await asyncio.gather(task, return_exceptions=True)
            await asyncio.sleep(0)

        records = [r for r in caplog.records if "module_runner_boom" in r.getMessage()]
        assert len(records) == 1
        assert records[0].levelno == logging.ERROR
        assert "setup vanished" in records[0].getMessage()

    async def test_cancellation_and_clean_exit_are_silent(self, caplog: pytest.LogCaptureFixture) -> None:
        registry = StreamRegistry()
        started = asyncio.Event()

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            cancelled = asyncio.create_task(_Park.forever(started), name="module_runner_cancelled")
            finished = asyncio.create_task(_Park.done(), name="module_runner_clean")
            registry.monitor_task(cancelled)
            registry.monitor_task(finished)
            await started.wait()
            cancelled.cancel()
            await asyncio.gather(cancelled, finished, return_exceptions=True)
            await asyncio.sleep(0)

        assert [r.getMessage() for r in caplog.records] == []
        assert registry._monitored_tasks == set()


@pytest.mark.lifecycle
class TestZombieReap:
    """A ``dial_consumer_<task_id>`` task that ends while its session is still registered is reaped."""

    @pytest.mark.parametrize(
        "task_id",
        ["zombie", "a_b_dial_consumer_c", "dial_consumer_", "run:2026.12-x"],
        ids=["plain", "id-contains-the-prefix", "id-is-the-prefix", "id-with-separators"],
    )
    async def test_the_session_named_by_the_task_is_unregistered_and_torn_down_and_only_that_one(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, task_id: str
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "10")
        registry = StreamRegistry()
        zombie, bystander = StreamSession(task_id=task_id), StreamSession(task_id=f"{task_id}-2")
        await registry.register(zombie)
        await registry.register(bystander)

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            dial = asyncio.create_task(
                _Park.fail(SystemError("dial-back finally never ran")), name=f"dial_consumer_{task_id}"
            )
            registry.monitor_task(dial)
            await asyncio.gather(dial, return_exceptions=True)
            await _Park.until_reaped(registry, task_id)
            await asyncio.sleep(0)

        # The backstop is the only trace of a dial-back that skipped its cleanup: it must reach the warning log.
        assert [(r.levelno, r.task_id, r.getMessage()) for r in caplog.records if "left open" in r.getMessage()] == [
            (logging.WARNING, task_id, "Stream session left open by its dial-back: closed now")
        ]
        assert registry.get(task_id) is None
        assert zombie._stop_event.is_set() is True
        assert registry.get(f"{task_id}-2") is bystander
        assert bystander._stop_event.is_set() is False
        # The reap task itself is supervised, then forgotten.
        assert registry._monitored_tasks == set()

    async def test_only_dial_consumer_tasks_reap_a_session(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The module runner of the same task ends long before the dial-back: it must not drop the session."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "10")
        registry = StreamRegistry()
        session = StreamSession(task_id="alive")
        await registry.register(session)

        for name in ("module_runner_alive", "peer_upstream_alive", "alive", "reap_alive", "xdial_consumer_alive"):
            task = asyncio.create_task(_Park.done(), name=name)
            registry.monitor_task(task)
            await task
        await asyncio.sleep(0.05)

        assert registry.get("alive") is session
        assert session._stop_event.is_set() is False

    async def test_a_dial_back_that_cleaned_up_after_itself_triggers_no_reap(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "10")
        registry = StreamRegistry()
        await registry.register(StreamSession(task_id="clean"))

        async def _dial_with_cleanup() -> None:
            await registry.unregister("clean")

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            dial = asyncio.create_task(_dial_with_cleanup(), name="dial_consumer_clean")
            registry.monitor_task(dial)
            await dial
            await asyncio.sleep(0.05)

        assert [r.getMessage() for r in caplog.records if "left open" in r.getMessage()] == []
        assert registry._monitored_tasks == set()

    @pytest.mark.concurrency
    async def test_a_session_registered_again_after_the_dial_back_cleaned_up_is_not_reaped(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Docs (StartStream): a failed dial-back "releases the claim, so the same task_id can be started again".

        The retry can register in the loop turn between the old dial-back's ``finally`` and its done-callback.
        """
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "10")
        registry = StreamRegistry()
        await registry.register(StreamSession(task_id="retried"))
        cleaned_up = asyncio.Event()
        retry = StreamSession(task_id="retried")

        async def _dial_with_cleanup() -> None:
            removed = await registry.unregister("retried")
            await removed.teardown()
            cleaned_up.set()

        async def _retried_start_stream() -> None:
            await cleaned_up.wait()
            await registry.register(retry)

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            dial = asyncio.create_task(_dial_with_cleanup(), name="dial_consumer_retried")
            registry.monitor_task(dial)
            await asyncio.gather(dial, _retried_start_stream())
            await asyncio.sleep(0.05)

        assert registry.get("retried") is retry
        assert retry._stop_event.is_set() is False
        assert [r.getMessage() for r in caplog.records if "left open" in r.getMessage()] == []


@pytest.mark.lifecycle
class TestShutdown:
    async def test_tasks_are_cancelled_and_awaited_before_the_remaining_sessions_are_swept(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Order matters: a dial-back's ``finally`` must still find its session, then the sweep takes the rest."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "10")
        registry = StreamRegistry()
        owned, orphan = StreamSession(task_id="owned"), StreamSession(task_id="orphan")
        await registry.register(owned)
        await registry.register(orphan)
        started = asyncio.Event()
        seen_in_finally: list[tuple[bool, bool]] = []

        async def _dial() -> None:
            try:
                await _Park.forever(started)
            finally:
                # Slow cleanup: shutdown must wait for it, not just request the cancel.
                await asyncio.sleep(0.05)
                seen_in_finally.append((registry.get("owned") is owned, orphan._stop_event.is_set()))
                await registry.unregister("owned")

        async def _crashes_on_cancel() -> None:
            try:
                await asyncio.Event().wait()
            finally:
                await _Park.fail(RuntimeError("cleanup failed"))

        dial = asyncio.create_task(_dial(), name="dial_consumer_owned")
        crashing = asyncio.create_task(_crashes_on_cancel(), name="module_runner_owned")
        registry.monitor_task(dial)
        registry.monitor_task(crashing)
        await started.wait()

        await registry.shutdown()

        assert seen_in_finally == [(True, False)]
        assert dial.cancelled() is True
        assert crashing.done() is True
        assert registry.active_count == 0
        assert orphan._stop_event.is_set() is True
        assert registry._monitored_tasks == set()

    async def test_shutdown_of_an_idle_registry_and_a_second_shutdown_are_no_ops(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "10")
        registry = StreamRegistry()
        await registry.shutdown()
        session = StreamSession(task_id="late")
        admitted = await registry.register(session)

        await registry.shutdown()
        await registry.shutdown()

        assert admitted is True
        assert session._stop_event.is_set() is True
        assert registry.active_count == 0


@pytest.mark.lifecycle
class TestCompareAndDelete:
    async def test_unregister_given_a_session_removes_only_that_session(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "10")
        registry = StreamRegistry()
        old, newer = StreamSession(task_id="same"), StreamSession(task_id="same")
        await registry.register(old)
        await registry.unregister("same")
        await registry.register(newer)

        assert await registry.unregister("same", old) is None
        assert registry.get("same") is newer
        assert await registry.unregister("same", newer) is newer
        assert registry.get("same") is None

    async def test_a_zombie_session_is_still_reaped_when_it_is_the_registered_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "10")
        registry = StreamRegistry()
        zombie = StreamSession(task_id="zombie")
        await registry.register(zombie)

        dial = asyncio.create_task(_Park.done(), name="dial_consumer_zombie")
        registry.monitor_task(dial)
        await dial
        await asyncio.sleep(0.05)

        assert registry.get("zombie") is None
        assert zombie._stop_event.is_set() is True
