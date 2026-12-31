"""``SharedRedisListener`` decision points, driven directly (``dispatch_signal``, ``register``, ``_parse_message``).

Every session is a real ``TaskSession`` over a real module and every task a real asyncio task, so
the "already cancelling" and "already done" decisions are taken on live state, not on values a
test wrote into a mock. The transport itself (PUBLISH → listen loop → task) is covered in
``test_redis_pubsub_isolated.py``.

Contract: ``redis_signal.py`` docstrings; CLAUDE.md "Signal Flow" (``dispatch_signal`` — first
cancel only); ``docs/gateway_protocol.md`` ("Repeated cancels are no-ops", "`invalidate` ... does
not affect any in-flight tasks").
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from typing import TYPE_CHECKING, Any

import pytest

pytest.importorskip("fakeredis")

from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.settings.redis import get_redis_settings
from tests.core.redis.redis_harness import RedisHarness

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Coroutine, Generator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient
    from digitalkin.core.task_manager.task_session import TaskSession

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(10)]


class CountingTask(asyncio.Task):  # type: ignore[type-arg]
    """A real task that counts the cancel requests that took effect (``Task.cancelling()`` needs Python 3.11)."""

    def __init__(self, coro: Coroutine[Any, Any, Any], *, name: str) -> None:
        super().__init__(coro, name=name)
        self.cancel_requests = 0

    def cancel(self, msg: Any = None) -> bool:
        requested = super().cancel(msg)
        self.cancel_requests += requested
        return requested


class Rig:
    """A started listener plus the real tasks and sessions registered on it."""

    def __init__(self, listener: SharedRedisListener) -> None:
        self.listener = listener
        self.tasks: dict[str, CountingTask] = {}
        self.sessions: dict[str, TaskSession] = {}

    def run(self, *task_ids: str) -> None:
        """Register one long-running task per id."""
        for task_id in task_ids:
            self.add(task_id, asyncio.sleep(30))

    def add(self, task_id: str, coro: Coroutine[Any, Any, Any]) -> CountingTask:
        """Register ``coro`` as the task of ``task_id``.

        Returns:
            The created task.
        """
        self.sessions[task_id] = RedisHarness.session(task_id)
        self.tasks[task_id] = CountingTask(coro, name=task_id)
        self.listener.register(task_id, self.sessions[task_id], self.tasks[task_id])
        return self.tasks[task_id]

    def send(self, task_id: str, data: dict[str, Any]) -> bool:
        """Dispatch ``data`` the way the listen loop does (raw JSON = the published string).

        Returns:
            ``dispatch_signal``'s verdict.
        """
        return self.listener.dispatch_signal(task_id, data, json.dumps(data))

    def state(self) -> dict[str, tuple[bool, str, int]]:
        """Side channel of every session and whether a cancel was requested on its task.

        Returns:
            ``{task_id: (cancel requested, pending_signal_action, last_signal_published_ns)}``.
        """
        return {
            task_id: (
                task.cancel_requests > 0 or task.cancelled(),
                self.sessions[task_id].pending_signal_action,
                self.sessions[task_id].last_signal_published_ns,
            )
            for task_id, task in self.tasks.items()
        }

    def counters(self, *names: str) -> tuple[int, ...]:
        """Selected listener counters.

        Returns:
            The counters in the order of ``names``.
        """
        return tuple(self.listener._counters[name] for name in names)


class _ScriptedPubSub:
    """Redis pub/sub connection whose ``get_message`` follows a script of errors and messages."""

    def __init__(self, script: list[Any], gate: asyncio.Event | None = None) -> None:
        self.script = script
        self.gate = gate
        self.psubscribed: list[str] = []
        self.closed = False

    async def psubscribe(self, *patterns: str) -> None:
        self.psubscribed.extend(patterns)

    async def punsubscribe(self, *_patterns: str) -> None:
        self.psubscribed.clear()

    async def aclose(self) -> None:
        self.closed = True

    async def get_message(self, **_kwargs: Any) -> dict[str, Any] | None:
        if self.gate is not None:
            await self.gate.wait()
        if not self.script:
            await asyncio.Event().wait()
        step = self.script.pop(0)
        if isinstance(step, Exception):
            raise step
        return step


@pytest.fixture(autouse=True)
def _clear_instances() -> Generator[None]:
    SharedRedisListener._instances.clear()
    yield
    SharedRedisListener._instances.clear()


@pytest.fixture
async def client() -> AsyncGenerator[RedisClient, None]:
    c = RedisHarness.client()
    yield c
    await c.close()


@pytest.fixture
async def rig(client: RedisClient) -> AsyncGenerator[Rig, None]:
    listener = SharedRedisListener(client)
    await listener.start()
    r = Rig(listener)
    yield r
    await RedisHarness.reap(*r.tasks.values())
    await listener.close()


@pytest.mark.unit
class TestDispatchRouting:
    """Which action does what, to which task."""

    @pytest.mark.parametrize(
        ("action", "cause"),
        [
            ("cancel", CancellationReason.SIGNAL_SERVICE_CANCEL),
            ("stop", CancellationReason.SIGNAL_SERVICE_STOP),
        ],
    )
    async def test_cancel_and_stop_mark_the_session_and_cancel_only_their_task(
        self, rig: Rig, action: str, cause: CancellationReason
    ) -> None:
        rig.run("t1", "t2", "t3")

        assert rig.send("t2", {"action": action, "task_id": "t2", "published_at_ns": 12_345}) is True

        assert rig.state() == {"t1": (False, "", 0), "t2": (True, action, 12_345), "t3": (False, "", 0)}
        assert rig.sessions["t2"].cancel_cause() is cause
        assert not rig.sessions["t2"].cancelled, "the session is marked cancelled by the executor, not by the listener"
        with pytest.raises(asyncio.CancelledError):
            await rig.tasks["t2"]
        assert not rig.tasks["t1"].done()
        assert not rig.tasks["t3"].done()

    @pytest.mark.parametrize(
        "data",
        [
            pytest.param({"action": "ping"}, id="unknown-action"),
            pytest.param({"action": ""}, id="empty-action"),
            pytest.param({"task_id": "t1"}, id="no-action"),
            pytest.param({"action": "CANCEL"}, id="uppercase-is-not-cancel"),
            pytest.param({"action": "cancelled"}, id="cancel-as-prefix"),
            pytest.param({"action": " stop"}, id="padded-stop"),
            pytest.param({"action": "pause", "published_at_ns": 77}, id="audit-only-with-timestamp"),
        ],
    )
    async def test_any_other_action_is_audit_only(self, rig: Rig, data: dict[str, Any]) -> None:
        rig.run("t1")

        assert rig.send("t1", data) is True
        await asyncio.sleep(0)

        assert rig.state() == {"t1": (False, "", 0)}
        assert rig.counters("received", "deduped") == (1, 0)

    @pytest.mark.parametrize(
        ("data", "published_ns"),
        [
            pytest.param({"action": "cancel"}, 0, id="absent"),
            pytest.param({"action": "cancel", "published_at_ns": None}, 0, id="null"),
            pytest.param({"action": "cancel", "published_at_ns": 0}, 0, id="zero"),
            pytest.param({"action": "cancel", "published_at_ns": 2**63 - 1}, 2**63 - 1, id="max-int64"),
        ],
    )
    async def test_publish_timestamp_is_carried_verbatim_or_zero(
        self, rig: Rig, data: dict[str, Any], published_ns: int
    ) -> None:
        rig.run("t1")

        assert rig.send("t1", data) is True

        assert rig.state() == {"t1": (True, "cancel", published_ns)}

    async def test_a_cancel_for_a_task_run_elsewhere_is_refused_quietly_and_never_remembered(
        self, rig: Rig, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Every process receives every cancel: the ones not running the task stay quiet at INFO."""
        rig.run("t1")
        data = {"action": "cancel", "task_id": "elsewhere", "published_at_ns": 5}

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            verdicts = [
                rig.send("elsewhere", data),
                rig.send("elsewhere", data),
                rig.send("t", data),
                rig.send("t10", data),
            ]

        assert verdicts == [False, False, False, False]
        skipped = [r for r in caplog.records if "ignored" in r.getMessage()]
        assert [(r.levelname, r.getMessage(), r.task_id) for r in skipped] == [  # type: ignore[attr-defined]
            ("DEBUG", "Signal cancel ignored: the task does not run here", task_id)
            for task_id in ("elsewhere", "elsewhere", "t", "t10")
        ]
        assert rig.listener._last_seen == {}, "foreign task ids must not accumulate in the dedup table"
        assert rig.counters("received", "deduped") == (4, 0)
        assert rig.state() == {"t1": (False, "", 0)}

    async def test_the_latency_is_logged_only_when_the_sender_gave_its_time(
        self, rig: Rig, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The SDK's own cancels carry no ``published_at_ns``: no figure is made up for them."""
        rig.run("own", "gateway")
        sent = time.time_ns() - 2_000_000_000

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            rig.send("own", {"action": "cancel"})
            rig.send("gateway", {"action": "cancel", "published_at_ns": sent})
            rig.send("_global_", {"action": "invalidate_setup", "setup_id": "setups:1"})
            rig.send("_global_", {"action": "invalidate_setup", "setup_id": "setups:2", "published_at_ns": sent})

        received = [r.getMessage() for r in caplog.records if "received" in r.getMessage()]
        assert received[0::2] == ["Signal cancel received", "Signal invalidate_setup received"]
        assert re.fullmatch(r"Signal cancel received 2\d{3}\.\d\d ms after it was sent", received[1])
        assert re.fullmatch(r"Signal invalidate_setup received 2\d{3}\.\d\d ms after it was sent", received[3])

    async def test_an_audit_action_for_an_unknown_task_is_still_accepted(self, rig: Rig) -> None:
        assert rig.send("unknown", {"action": "ping", "task_id": "unknown"}) is True
        assert rig.listener._last_seen == {}


@pytest.mark.idempotency
class TestFirstCancelOnly:
    """Only the first cancel/stop lands (CLAUDE.md Signal Flow; docs: "Repeated cancels are no-ops")."""

    async def test_later_signals_are_refused_while_the_first_is_pending(
        self, rig: Rig, caplog: pytest.LogCaptureFixture
    ) -> None:
        rig.run("t1", "t2")
        first = {"action": "cancel", "task_id": "t1", "published_at_ns": 1}
        later = [
            {"action": "stop", "task_id": "t1", "published_at_ns": 2},
            {"action": "cancel", "task_id": "t1", "published_at_ns": 3},
        ]

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            verdicts = [rig.send("t1", first), *(rig.send("t1", data) for data in later)]

        assert verdicts == [True, False, False]
        assert rig.state() == {"t1": (True, "cancel", 1), "t2": (False, "", 0)}
        assert rig.tasks["t1"].cancel_requests == 1, "a second task.cancel() would interrupt the module's stop()"
        assert rig.sessions["t1"].cancel_cause() is CancellationReason.SIGNAL_SERVICE_CANCEL
        assert [r.getMessage() for r in caplog.records if "ignored" in r.getMessage()] == [
            f"Signal {data['action']} ignored: the task is already being cancelled" for data in later
        ]

    async def test_a_stop_first_is_not_downgraded_by_a_later_cancel(self, rig: Rig) -> None:
        rig.run("t1")

        assert rig.send("t1", {"action": "stop", "published_at_ns": 8}) is True
        assert rig.send("t1", {"action": "cancel", "published_at_ns": 9}) is False

        assert rig.state() == {"t1": (True, "stop", 8)}
        assert rig.sessions["t1"].cancel_cause() is CancellationReason.SIGNAL_SERVICE_STOP

    async def test_a_session_already_cancelled_for_another_reason_is_left_alone(self, rig: Rig) -> None:
        rig.run("t1", "t2")
        # The manager's timeout got there first; the task is still unwinding (not done).
        await rig.sessions["t1"]._handle_cancel(CancellationReason.TIMEOUT)

        assert rig.send("t1", {"action": "cancel", "task_id": "t1", "published_at_ns": 3}) is False
        assert rig.send("t2", {"action": "cancel", "task_id": "t2", "published_at_ns": 4}) is True

        assert rig.state() == {"t1": (False, "", 0), "t2": (True, "cancel", 4)}
        assert rig.sessions["t1"].cancellation_reason is CancellationReason.TIMEOUT

    async def test_a_task_that_just_finished_is_not_touched(self, rig: Rig, caplog: pytest.LogCaptureFixture) -> None:
        async def quick() -> str:  # ruff: ignore[unused-async]
            return "done"

        task = rig.add("t1", quick())
        # One loop turn: the task has finished, its done-callback (which unregisters it) has not run yet.
        await asyncio.sleep(0)
        assert task.done()
        assert "t1" in rig.listener._task_refs

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            verdict = rig.send("t1", {"action": "cancel", "task_id": "t1", "published_at_ns": 6})

        assert verdict is False
        skipped = [r for r in caplog.records if "ignored" in r.getMessage()]
        assert [(r.getMessage(), r.task_id) for r in skipped] == [  # type: ignore[attr-defined]
            ("Signal cancel ignored: the task already ended", "t1")
        ]
        assert (rig.sessions["t1"].pending_signal_action, rig.sessions["t1"].last_signal_published_ns) == ("", 0)
        assert task.result() == "done"


@pytest.mark.idempotency
class TestDedup:
    """An identical payload delivered twice in a row for an owned task is dispatched once."""

    async def test_dedup_is_per_task_and_only_against_the_last_payload(self, rig: Rig) -> None:
        rig.run("t1", "t2")
        a = {"action": "ping", "published_at_ns": 1}
        b = {"action": "ping", "published_at_ns": 2}

        verdicts = [
            rig.send("t1", a),
            rig.send("t1", a),
            rig.send("t2", a),
            rig.send("t1", b),
            rig.send("t1", a),
            rig.send("t2", a),
        ]

        assert verdicts == [True, False, True, True, True, False]
        assert rig.counters("received", "deduped") == (4, 2)
        assert rig.listener._last_seen == {"t1": json.dumps(a), "t2": json.dumps(a)}

    async def test_dedup_compares_the_raw_published_string(self, rig: Rig) -> None:
        rig.run("t1")
        data = {"action": "ping", "published_at_ns": 1}

        assert rig.listener.dispatch_signal("t1", data, '{"action": "ping", "published_at_ns": 1}') is True
        assert rig.listener.dispatch_signal("t1", data, '{"published_at_ns": 1, "action": "ping"}') is True
        assert rig.listener.dispatch_signal("t1", data, '{"published_at_ns": 1, "action": "ping"}') is False

    async def test_a_duplicated_cancel_is_counted_as_a_duplicate_not_as_a_second_cancel(self, rig: Rig) -> None:
        rig.run("t1")
        data = {"action": "cancel", "task_id": "t1", "published_at_ns": 4}

        assert [rig.send("t1", data), rig.send("t1", data)] == [True, False]

        assert rig.counters("received", "deduped") == (1, 1)
        assert rig.tasks["t1"].cancel_requests == 1

    async def test_the_dedup_entry_dies_with_the_task(self, rig: Rig) -> None:
        async def quick() -> None:
            await asyncio.sleep(0.01)

        data = {"action": "ping", "published_at_ns": 1}
        first = rig.add("t1", quick())
        rig.run("t2")
        assert [rig.send("t1", data), rig.send("t2", data)] == [True, True]

        await first
        await asyncio.sleep(0)

        assert rig.listener._last_seen == {"t2": json.dumps(data)}
        # A new run under the same id must receive the very same payload.
        rig.add("t1", asyncio.sleep(30))
        assert rig.send("t1", data) is True


@pytest.mark.unit
class TestInvalidate:
    """``invalidate_<scope>`` goes to the cache invalidator and never to a task."""

    @staticmethod
    def _recording(rig: Rig) -> list[tuple[str, str]]:
        calls: list[tuple[str, str]] = []

        async def invalidator(scope: str, setup_id: str) -> None:  # ruff: ignore[unused-async]
            calls.append((scope, setup_id))

        rig.listener.set_cache_invalidator(invalidator)
        return calls

    async def test_scope_is_the_upper_cased_suffix_and_setup_id_defaults_to_empty(self, rig: Rig) -> None:
        calls = self._recording(rig)
        rig.run("t1")

        verdicts = [
            rig.send("_global_", {"action": "invalidate_tools", "setup_id": "setups:1", "published_at_ns": 1}),
            rig.send(
                "_global_", {"action": "invalidate_setup", "setup_id": "setups:2", "published_at_ns": 2, "origin": None}
            ),
            rig.send("_global_", {"action": "invalidate_all", "published_at_ns": 3, "origin": "another-process"}),
            rig.send("_global_", {"action": "invalidate_Tool_Cache", "setup_id": "setups:4", "published_at_ns": 4}),
        ]
        await asyncio.sleep(0.01)

        assert verdicts == [True, True, True, True]
        assert calls == [("TOOLS", "setups:1"), ("SETUP", "setups:2"), ("ALL", ""), ("TOOL_CACHE", "setups:4")]
        assert rig.counters("received", "invalidated") == (4, 4)
        assert rig.state() == {"t1": (False, "", 0)}

    async def test_own_broadcast_is_acknowledged_but_not_applied_twice(self, rig: Rig) -> None:
        calls = self._recording(rig)

        own = {
            "action": "invalidate_setup",
            "setup_id": "setups:1",
            "published_at_ns": 1,
            "origin": SharedRedisListener.PROCESS_ID,
        }
        near_miss = {**own, "published_at_ns": 2, "origin": SharedRedisListener.PROCESS_ID.upper() + "x"}
        assert [rig.send("_global_", own), rig.send("_global_", near_miss)] == [True, True]
        await asyncio.sleep(0.01)

        assert calls == [("SETUP", "setups:1")], "only an origin equal to this process is skipped"
        assert rig.counters("received", "invalidated") == (2, 1)

    async def test_process_id_identifies_the_process_not_the_listener(self, client: RedisClient) -> None:
        pid = SharedRedisListener.PROCESS_ID

        assert len(pid) == 32
        assert int(pid, 16) >= 0
        assert pid == pid.lower()
        assert SharedRedisListener(client).PROCESS_ID == SharedRedisListener(client).PROCESS_ID == pid

    async def test_two_invalidations_of_one_setup_both_apply_but_a_redelivery_does_not(self, rig: Rig) -> None:
        calls = self._recording(rig)
        first = {"action": "invalidate_tools", "setup_id": "setups:1", "published_at_ns": 10, "origin": "peer"}
        second = {**first, "published_at_ns": 11}

        verdicts = [rig.send("_global_", first), rig.send("_global_", first), rig.send("_global_", second)]
        await asyncio.sleep(0.01)

        assert verdicts == [True, False, True]
        assert calls == [("TOOLS", "setups:1"), ("TOOLS", "setups:1")]
        assert rig.counters("received", "deduped", "invalidated") == (2, 1, 2)

    async def test_an_invalidate_on_a_task_channel_does_not_cancel_that_task(self, rig: Rig) -> None:
        calls = self._recording(rig)
        rig.run("t1")

        assert rig.send("t1", {"action": "invalidate_setup", "setup_id": "setups:1", "published_at_ns": 1}) is True
        await asyncio.sleep(0.01)

        assert calls == [("SETUP", "setups:1")]
        assert rig.state() == {"t1": (False, "", 0)}

    async def test_without_an_invalidator_the_signal_is_counted_and_dropped(self, rig: Rig) -> None:
        assert (
            rig.send("_global_", {"action": "invalidate_tools", "setup_id": "setups:1", "published_at_ns": 1}) is True
        )
        assert rig.counters("received", "invalidated") == (1, 1)

    async def test_a_failing_invalidator_does_not_stop_later_signals(
        self, rig: Rig, caplog: pytest.LogCaptureFixture
    ) -> None:
        calls: list[str] = []

        async def invalidator(scope: str, setup_id: str) -> None:  # ruff: ignore[unused-async]
            calls.append(setup_id)
            if setup_id == "setups:bad":
                msg = "cache backend down"
                raise RuntimeError(msg)

        rig.listener.set_cache_invalidator(invalidator)
        rig.run("t1")

        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            rig.send("_global_", {"action": "invalidate_tools", "setup_id": "setups:bad", "published_at_ns": 1})
            await asyncio.sleep(0.01)
            rig.send("_global_", {"action": "invalidate_tools", "setup_id": "setups:good", "published_at_ns": 2})
            await asyncio.sleep(0.01)

        assert calls == ["setups:bad", "setups:good"]
        assert [r.getMessage() for r in caplog.records if r.getMessage().startswith("Background task")] == [
            "Background task 'invalidate_invalidate_tools' failed with RuntimeError: cache backend down"
        ], "the SDK names the failed invalidation itself, not only asyncio's 'never retrieved' warning at GC"
        assert rig.send("t1", {"action": "cancel", "published_at_ns": 3}) is True


@pytest.mark.lifecycle
class TestRegistration:
    """register / unregister / automatic removal when the task ends."""

    async def test_register_before_start_is_refused_and_stores_nothing(self, client: RedisClient) -> None:
        listener = SharedRedisListener(client)
        task = asyncio.create_task(asyncio.sleep(30))
        try:
            with pytest.raises(RuntimeError, match=r"register called before start\(\)"):
                listener.register("t1", RedisHarness.session("t1"), task)
            assert (listener._task_refs, listener._task_sessions, listener._counters["subscribed"]) == ({}, {}, 0)
        finally:
            await RedisHarness.reap(task)

    async def test_max_tasks_is_a_hard_cap_that_a_finished_task_frees(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_SIGNAL_MAX_TASKS", "2")
        get_redis_settings.cache_clear()
        listener = SharedRedisListener(client)
        await listener.start()
        rig = Rig(listener)
        try:
            rig.run("t1", "t2")
            overflow = asyncio.create_task(asyncio.sleep(30))
            rig.tasks["overflow"] = overflow
            rig.sessions["overflow"] = RedisHarness.session("t3")

            with pytest.raises(RuntimeError, match=r"max tasks \(2\) exceeded"):
                listener.register("t3", rig.sessions["overflow"], overflow)

            assert list(listener._task_refs) == ["t1", "t2"]
            assert list(listener._task_sessions) == ["t1", "t2"]
            assert listener._counters["subscribed"] == 2
            assert rig.send("t3", {"action": "cancel", "published_at_ns": 1}) is False

            rig.tasks["t1"].cancel()
            await asyncio.gather(rig.tasks["t1"], return_exceptions=True)
            await asyncio.sleep(0)
            listener.register("t3", rig.sessions["overflow"], overflow)

            assert list(listener._task_refs) == ["t2", "t3"]
            assert rig.send("t3", {"action": "cancel", "published_at_ns": 2}) is True
        finally:
            await RedisHarness.reap(*rig.tasks.values())
            await listener.close()

    @pytest.mark.parametrize("ending", ["returns", "raises", "cancelled"])
    async def test_a_finished_task_is_forgotten_whatever_its_outcome(self, rig: Rig, ending: str) -> None:
        gate = asyncio.Event()

        async def body() -> None:
            await gate.wait()
            if ending == "raises":
                msg = "module crashed"
                raise ValueError(msg)

        task = rig.add("t1", body())
        rig.run("t2")
        rig.send("t1", {"action": "ping", "published_at_ns": 1})
        rig.send("t2", {"action": "ping", "published_at_ns": 1})

        if ending == "cancelled":
            task.cancel()
        gate.set()
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.sleep(0)

        assert list(rig.listener._task_refs) == ["t2"]
        assert list(rig.listener._task_sessions) == ["t2"]
        assert list(rig.listener._last_seen) == ["t2"]
        assert rig.send("t1", {"action": "cancel", "published_at_ns": 2}) is False

    async def test_unregister_forgets_one_task_and_keeps_the_listen_loop(self, rig: Rig) -> None:
        """Loop lifetime is process-wide; emptying the registry must not stop it."""
        rig.run("t1", "t2")
        rig.send("t1", {"action": "ping", "published_at_ns": 1})

        rig.listener.unregister("t1")
        rig.listener.unregister("t1")
        rig.listener.unregister("never-registered")

        assert list(rig.listener._task_refs) == ["t2"]
        assert rig.listener._last_seen == {}
        assert rig.send("t1", {"action": "cancel", "published_at_ns": 2}) is False
        assert not rig.tasks["t1"].done(), "unregistering does not cancel the task"

        rig.listener.unregister("t2")

        assert rig.listener._listen_task is not None
        assert not rig.listener._listen_task.done()
        assert not rig.listener._stop_event.is_set()
        rig.run("t3")
        assert rig.send("t3", {"action": "cancel", "published_at_ns": 3}) is True

    async def test_a_run_ending_after_its_successor_registered_leaves_the_successor_registered(self, rig: Rig) -> None:
        """The predecessor's done-callback must not drop the newer run, nor its dedup memory mute the newer run."""
        predecessor = rig.add("t1", asyncio.sleep(30))
        assert rig.send("t1", {"action": "cancel", "published_at_ns": 5}) is True
        successor = rig.add("t1", asyncio.sleep(30))
        await asyncio.gather(predecessor, return_exceptions=True)
        await asyncio.sleep(0)

        assert predecessor.cancelled()
        assert rig.listener._task_refs == {"t1": successor}
        assert rig.listener._task_sessions == {"t1": rig.sessions["t1"]}
        assert rig.send("t1", {"action": "cancel", "published_at_ns": 5}) is True, "the identical cancel was deduped"
        assert rig.state() == {"t1": (True, "cancel", 5)}

        await asyncio.gather(successor, return_exceptions=True)
        await asyncio.sleep(0)
        assert rig.listener._task_refs == {}


@pytest.mark.unit
class TestInstanceRegistry:
    """``get_or_create`` / ``singleton_or_none`` bookkeeping (close-on-last-release is in the pub/sub file)."""

    async def test_one_instance_per_key_with_a_reference_count(self, client: RedisClient) -> None:
        a1 = SharedRedisListener.get_or_create("redis://a:6379/0", client)
        a2 = SharedRedisListener.get_or_create("redis://a:6379/0", client)
        b = SharedRedisListener.get_or_create("redis://b:6379/0", client)

        assert a1 is a2
        assert b is not a1
        assert (a1._refcount, b._refcount) == (2, 1)
        assert list(SharedRedisListener._instances) == ["redis://a:6379/0", "redis://b:6379/0"]

    async def test_singleton_or_none_reports_zero_one_or_too_many(self, client: RedisClient) -> None:
        assert SharedRedisListener.singleton_or_none() is None

        solo = SharedRedisListener.get_or_create("redis://a:6379/0", client)
        SharedRedisListener.get_or_create("redis://a:6379/0", client)
        assert SharedRedisListener.singleton_or_none() is solo

        SharedRedisListener.get_or_create("redis://b:6379/0", client)
        with pytest.raises(
            RuntimeError, match=r"Multiple SharedRedisListener instances \(2\) — singleton invariant violated"
        ):
            SharedRedisListener.singleton_or_none()

        await SharedRedisListener.release("redis://b:6379/0")
        assert SharedRedisListener.singleton_or_none() is solo


@pytest.mark.wire
class TestParseMessage:
    """``_parse_message``: what redis-py hands over for every kind of pub/sub frame."""

    @pytest.mark.parametrize(
        ("msg", "expected"),
        [
            pytest.param(
                {
                    "type": "pmessage",
                    "pattern": b"signal_ch:*",
                    "channel": b"signal_ch:t1",
                    "data": b'{"action": "cancel"}',
                },
                ("t1", {"action": "cancel"}, '{"action": "cancel"}'),
                id="pmessage-bytes",
            ),
            pytest.param(
                {"type": "message", "pattern": None, "channel": "signal_ch:t1", "data": '{"action":"stop","n":1.5}'},
                ("t1", {"action": "stop", "n": 1.5}, '{"action":"stop","n":1.5}'),
                id="message-decoded-strings",
            ),
            pytest.param(
                {"type": "pmessage", "channel": b"signal_ch:missions:m:task:7", "data": b"{}"},
                ("missions:m:task:7", {}, "{}"),
                id="task-id-with-colons",
            ),
            pytest.param(
                {"type": "pmessage", "channel": b"signal_ch:signal_ch:t1", "data": b"{}"},
                ("signal_ch:t1", {}, "{}"),
                id="prefix-stripped-once",
            ),
            pytest.param(
                {
                    "type": "pmessage",
                    "channel": b"signal_ch:_global_",
                    "data": b'{"published_at_ns": 18446744073709551615}',
                },
                ("_global_", {"published_at_ns": 18446744073709551615}, '{"published_at_ns": 18446744073709551615}'),
                id="uint64-timestamp-kept-exact",
            ),
            pytest.param(
                {"type": "pmessage", "channel": "signal_ch:tâche".encode(), "data": '{"note": "é"}'.encode()},
                ("tâche", {"note": "é"}, '{"note": "é"}'),
                id="utf8",
            ),
        ],
    )
    def test_usable_frames(self, msg: dict[str, Any], expected: tuple[str, dict[str, Any], str]) -> None:
        assert SharedRedisListener._parse_message(msg) == expected

    @pytest.mark.parametrize(
        "msg",
        [
            pytest.param(
                {"type": "psubscribe", "pattern": None, "channel": b"signal_ch:*", "data": 1}, id="psubscribe-ack"
            ),
            pytest.param(
                {"type": "punsubscribe", "pattern": None, "channel": b"signal_ch:*", "data": 0}, id="punsubscribe-ack"
            ),
            pytest.param({"type": "subscribe", "channel": b"signal_ch:t1", "data": 1}, id="subscribe-ack"),
            pytest.param({"type": "pong", "channel": b"signal_ch:t1", "data": b"{}"}, id="pong"),
            pytest.param({"type": "pmessage", "channel": b"signal_chx:t1", "data": b"{}"}, id="look-alike-prefix"),
            pytest.param(
                {"type": "pmessage", "channel": b"task:signal_ch:t1", "data": b"{}"}, id="prefix-not-at-start"
            ),
            pytest.param({"type": "pmessage", "channel": b"SIGNAL_CH:t1", "data": b"{}"}, id="prefix-case"),
            pytest.param({"type": "pmessage", "channel": b"signal_ch:t1", "data": b"{oops"}, id="broken-json"),
            pytest.param({"type": "pmessage", "channel": b"signal_ch:t1", "data": b""}, id="empty-payload"),
            pytest.param({"type": "pmessage", "channel": b"signal_ch:t1", "data": None}, id="no-payload"),
            pytest.param({"type": "pmessage", "channel": b"signal_ch:t1", "data": 3}, id="integer-payload"),
        ],
    )
    def test_unusable_frames_are_refused(self, msg: dict[str, Any]) -> None:
        assert SharedRedisListener._parse_message(msg) is None

    @pytest.mark.parametrize(
        "data",
        [
            pytest.param(b"[1, 2]", id="json-array"),
            pytest.param(b"null", id="json-null"),
            pytest.param(b'"cancel"', id="json-string"),
            pytest.param(b"7", id="json-number"),
            pytest.param(b"\xff\xfe\x00", id="not-utf8"),
        ],
    )
    def test_a_payload_that_is_not_a_json_object_is_refused(self, data: bytes) -> None:
        assert (
            SharedRedisListener._parse_message({"type": "pmessage", "channel": b"signal_ch:t1", "data": data}) is None
        )

    @pytest.mark.parametrize(
        "data",
        [
            pytest.param(b'{"action": 5}', id="action-number"),
            pytest.param(b'{"action": null}', id="action-null"),
            pytest.param(b'{"action": ["cancel"]}', id="action-list"),
            pytest.param(b'{"action": "cancel", "published_at_ns": "soon"}', id="timestamp-string"),
            pytest.param(b'{"action": "cancel", "published_at_ns": 1.5}', id="timestamp-float"),
            pytest.param(b'{"action": "cancel", "published_at_ns": 18446744073709551616}', id="timestamp-past-uint64"),
            pytest.param(b'{"action": "cancel", "published_at_ns": ' + b"9" * 400 + b"}", id="timestamp-past-float"),
            pytest.param(b'{"action": "cancel", "published_at_ns": ' + b"9" * 5000 + b"}", id="int-too-long-to-parse"),
        ],
    )
    def test_an_object_with_a_wrong_typed_field_is_refused(self, data: bytes) -> None:
        """``dispatch_signal`` calls ``str`` methods on ``action`` and float maths on ``published_at_ns``."""
        assert (
            SharedRedisListener._parse_message({"type": "pmessage", "channel": b"signal_ch:t1", "data": data}) is None
        )

    @pytest.mark.parametrize(
        ("data", "expected"),
        [
            pytest.param(b'{"published_at_ns": null}', {"published_at_ns": None}, id="timestamp-null"),
            pytest.param(
                b'{"action": "cancel", "published_at_ns": 0}',
                {"action": "cancel", "published_at_ns": 0},
                id="timestamp-zero",
            ),
        ],
    )
    def test_an_absent_or_zero_timestamp_is_usable(self, data: bytes, expected: dict[str, Any]) -> None:
        assert SharedRedisListener._parse_message({"type": "pmessage", "channel": b"signal_ch:t1", "data": data}) == (
            "t1",
            expected,
            data.decode(),
        )


@pytest.mark.chaos
class TestListenLoopRecovery:
    """Transient Redis errors: close the connection, back off exponentially, resubscribe, keep the registry."""

    async def test_backoff_doubles_from_100ms_caps_at_10s_and_resets_after_a_good_read(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        cancel = json.dumps({"action": "cancel", "task_id": "t1", "published_at_ns": 3})
        outage = asyncio.Event()
        scripts: list[list[Any]] = [
            *[[RedisConnectionError("down")] for _ in range(10)],
            [None, RedisConnectionError("blip")],  # one good read resets the backoff, then one more failure
            [{"type": "pmessage", "pattern": b"signal_ch:*", "channel": b"signal_ch:t1", "data": cancel.encode()}],
        ]
        handed_out: list[_ScriptedPubSub] = []

        class _Client:
            def pubsub(self) -> _ScriptedPubSub:
                handed_out.append(_ScriptedPubSub(scripts[len(handed_out)], gate=None if handed_out else outage))
                return handed_out[-1]

        sleeps: list[float] = []
        real_sleep = asyncio.sleep

        async def recording_sleep(delay: float, *args: Any) -> None:
            if delay >= 0.1:  # the listener's backoff; the test itself only polls in 5 ms steps
                sleeps.append(delay)
                delay = 0
            await real_sleep(delay, *args)

        monkeypatch.setattr(asyncio, "sleep", recording_sleep)
        listener = SharedRedisListener(_Client())  # type: ignore[arg-type]
        await listener.start()
        rig = Rig(listener)
        rig.add("t1", asyncio.Event().wait())
        try:
            outage.set()

            assert await RedisHarness.until(rig.tasks["t1"].done), "the registry must survive every reconnect"
            assert rig.tasks["t1"].cancelled()
            assert sleeps == [0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 6.4, 10.0, 10.0, 10.0, 0.1]
            assert listener._counters["restarts"] == 11
            assert [ps.closed for ps in handed_out] == [True] * 11 + [False]
            assert [ps.psubscribed for ps in handed_out] == [["signal_ch:*"]] * 12
            assert rig.sessions["t1"].pending_signal_action == "cancel"
            assert rig.sessions["t1"].last_signal_published_ns == 3
        finally:
            await RedisHarness.reap(*rig.tasks.values())
            await listener.close()


@pytest.mark.unit
class TestAuditLogs:
    """Operator-facing log lines that tell processes apart on a shared Redis."""

    async def test_boot_log_names_the_pattern_and_this_process(
        self, client: RedisClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        listener = SharedRedisListener(client)
        try:
            with caplog.at_level(logging.DEBUG, logger="digitalkin"):
                await listener.start()
                await listener.start()

            boot = [r.getMessage() for r in caplog.records if "subscribed" in r.getMessage()]
            assert len(boot) == 1, "a second start() must not subscribe again"
            assert boot[0].startswith(f"Signal listener {SharedRedisListener.PROCESS_ID} subscribed to signal_ch:* in ")
        finally:
            await listener.close()

    async def test_periodic_counters_line_reports_the_real_counts(
        self, client: RedisClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        listener = SharedRedisListener(client)
        await listener.start()
        rig = Rig(listener)
        try:
            rig.run("t1", "t2")
            ping = {"action": "ping", "published_at_ns": 1}
            rig.send("t1", ping)
            rig.send("t1", ping)
            rig.send(
                "_global_", {"action": "invalidate_tools", "setup_id": "s", "published_at_ns": 2, "origin": "peer"}
            )
            rig.listener.unregister("t2")

            with caplog.at_level(logging.DEBUG, logger="digitalkin"):
                # The line is due every 60 s: make it overdue.
                listener._last_counters_log = time.monotonic() - 61
                assert await RedisHarness.until(
                    lambda: any("since its start" in r.getMessage() for r in caplog.records)
                )
                await asyncio.sleep(0.6)

            lines = [r.getMessage() for r in caplog.records if "since its start" in r.getMessage()]
            expected = (
                f"Signal listener {SharedRedisListener.PROCESS_ID} since its start: 2 signals received "
                "(1 cache invalidations), 1 duplicates ignored, 2 tasks registered (1 now), 0 restarts"
            )
            assert lines == [expected], "one line per period, not one per loop turn"
        finally:
            await RedisHarness.reap(*rig.tasks.values())
            await listener.close()

    async def test_an_idle_connection_still_reports_its_counters(self, caplog: pytest.LogCaptureFixture) -> None:
        """redis-py's ``get_message(timeout=None)`` parks forever; the loop must poll with a finite timeout."""

        class _IdlePubSub(_ScriptedPubSub):
            async def get_message(self, **kwargs: Any) -> dict[str, Any] | None:
                if kwargs.get("timeout") is None:
                    await asyncio.Event().wait()
                await asyncio.sleep(kwargs["timeout"])
                return None

        class _Client:
            def pubsub(self) -> _IdlePubSub:
                return _IdlePubSub([])

        listener = SharedRedisListener(_Client())  # type: ignore[arg-type]
        await listener.start()
        try:
            with caplog.at_level(logging.DEBUG, logger="digitalkin"):
                listener._last_counters_log = time.monotonic() - 61
                assert await RedisHarness.until(
                    lambda: any("since its start" in r.getMessage() for r in caplog.records)
                ), "no counters line while no signal arrives"
        finally:
            await listener.close()


@pytest.mark.performance
class TestRegisterIsFast:
    """register() must not be on a slow path — guards against re-introducing per-task subscribe."""

    async def test_register_unaffected_by_slow_psubscribe(self) -> None:
        """A slow PSUBSCRIBE happens once in start(); register() never subscribes again."""

        class _SlowPubSub(_ScriptedPubSub):
            def __init__(self) -> None:
                super().__init__([])
                self.psubscribe_calls = 0

            # Sync def returning the coroutine, so the counter ticks when psubscribe is
            # *called* — an unawaited fire-and-forget re-subscribe is caught too.
            def psubscribe(self, *patterns: str) -> Coroutine[Any, Any, None]:  # type: ignore[override]
                self.psubscribe_calls += 1
                return self._slow_psubscribe(*patterns)

            async def _slow_psubscribe(self, *patterns: str) -> None:
                await asyncio.sleep(0.5)
                self.psubscribed.extend(patterns)

        pubsub = _SlowPubSub()

        class _Client:
            def pubsub(self) -> _SlowPubSub:
                return pubsub

        listener = SharedRedisListener(_Client())  # type: ignore[arg-type]
        rig = Rig(listener)
        try:
            await listener.start()  # the slow PSUBSCRIBE happens here, once.
            # Warm the settings singleton: the autouse cache-clearing fixture leaves it
            # cold, and register() reads it — timing its first pydantic construction
            # would measure the test harness, not the code under test.
            get_redis_settings()
            sessions = [RedisHarness.session(f"t{i}") for i in range(20)]
            tasks = [asyncio.create_task(asyncio.sleep(30)) for _ in range(20)]
            rig.tasks = {f"t{i}": task for i, task in enumerate(tasks)}
            t0 = time.perf_counter_ns()
            for i in range(20):
                listener.register(f"t{i}", sessions[i], tasks[i])
            elapsed_ms = (time.perf_counter_ns() - t0) / 1e6

            # The actual invariant: a per-task subscribe must never come back.
            assert pubsub.psubscribe_calls == 1, "register() must not subscribe per task"
            # Wall-clock backstop for a *blocking* re-subscribe, which the injected pubsub
            # makes cost 0.5 s each. Sized to separate that from a few dict writes without
            # making CI machine speed the thing under test.
            assert elapsed_ms < 200.0, f"20 register() calls blocked {elapsed_ms:.1f}ms — perf regression"
            assert len(listener._task_refs) == 20
        finally:
            await RedisHarness.reap(*rig.tasks.values())
            await listener.close()
