"""``SharedRedisListener`` against real Redis pub/sub, with real ``TaskSession`` objects.

Contract (class and method docstrings, ``docs/gateway_protocol.md`` Cancelling): one
``PSUBSCRIBE signal_ch:*`` per process; ``cancel``/``stop`` for a registered, running task
write the action on its session and cancel its asyncio task, once; any other action is
audit-only; a payload that is not a usable signal is ignored (``_parse_message`` returns
``None``) and the loop keeps serving; the listener survives a dropped connection.

The channel is shared by every replica and by the backend: payloads here include what a peer
could publish, not only what this SDK's ``SendSignal`` emits.
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import TYPE_CHECKING, Any

import pytest

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from tests.integration.redis._sdk_stack import Knobs, SdkStack

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient
    from digitalkin.core.task_manager.task_session import TaskSession

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(30)]


class _Rig:
    """A started listener plus real sessions, each with a real asyncio task that outlives a cancel.

    Like a module unwinding through ``stop()``, a task stays registered after it was cancelled;
    it counts the ``CancelledError`` it receives, so "cancelled once" is observed, not mocked.
    """

    def __init__(self, redis_client: RedisClient) -> None:
        self.redis = redis_client
        self.listener = SharedRedisListener(redis_client)
        self.sessions: dict[str, TaskSession] = {}
        self.tasks: dict[str, asyncio.Task[None]] = {}
        self.hits: dict[str, int] = {}
        self._finish: dict[str, asyncio.Event] = {}

    def add(self, task_id: str) -> TaskSession:
        finish = self._finish[task_id] = asyncio.Event()
        self.hits[task_id] = 0

        async def _run() -> None:
            while not finish.is_set():
                try:
                    await finish.wait()
                except asyncio.CancelledError:
                    self.hits[task_id] += 1

        session = SdkStack.session(task_id)
        task = asyncio.create_task(_run(), name=f"{task_id}_main")
        self.sessions[task_id], self.tasks[task_id] = session, task
        try:
            self.listener.register(task_id, session, task)
        except RuntimeError:
            finish.set()
            del self.sessions[task_id], self.tasks[task_id], self.hits[task_id]
            raise
        return session

    async def finish(self, task_id: str) -> None:
        self._finish[task_id].set()
        await self.tasks[task_id]
        await asyncio.sleep(0)

    async def publish(self, task_id: str, payload: Any) -> None:
        await self.redis.publish(f"signal_ch:{task_id}", payload if isinstance(payload, str) else json.dumps(payload))

    async def settle(self, taken: int) -> None:
        """Wait until the listener has taken ``taken`` messages, then let the cancels land."""
        for _ in range(75):
            if self.listener._counters["received"] + self.listener._counters["deduped"] >= taken:
                break
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.05)

    def cancelled(self) -> dict[str, bool]:
        return {task_id: hits > 0 for task_id, hits in self.hits.items()}

    async def close(self) -> None:
        for task_id in list(self.tasks):
            await self.finish(task_id)
        await self.listener.close()


@pytest.fixture
async def rig(redis_client: RedisClient) -> AsyncIterator[_Rig]:
    SdkStack.reset_singletons()
    rig = _Rig(redis_client)
    await rig.listener.start()
    yield rig
    await rig.close()
    SdkStack.reset_singletons()


@pytest.mark.contract
class TestDispatch:
    @pytest.mark.parametrize(
        ("action", "pending", "cancels"),
        [("cancel", "cancel", True), ("stop", "stop", True), ("pause", "", False), ("CANCEL", "", False)],
    )
    async def test_only_cancel_and_stop_cancel_and_only_the_addressed_task(
        self, rig: _Rig, action: str, pending: str, cancels: bool
    ) -> None:
        for task_id in ("job", "job:1", "job:2"):
            rig.add(task_id)
        stamp = time.time_ns()

        await rig.publish("job:1", {"action": action, "task_id": "job:1", "published_at_ns": stamp})
        await rig.settle(1)

        assert rig.cancelled() == {"job": False, "job:1": cancels, "job:2": False}
        assert {tid: s.pending_signal_action for tid, s in rig.sessions.items()} == {
            "job": "",
            "job:1": pending,
            "job:2": "",
        }
        assert rig.sessions["job:1"].last_signal_published_ns == (stamp if cancels else 0)
        assert rig.sessions["job:1"].cancel_cause().value == (f"signal_service_{action}" if cancels else "unknown")

    async def test_the_channel_names_the_task_not_the_payload(self, rig: _Rig) -> None:
        """Routing is by channel: a payload naming another task cannot redirect a cancel to it."""
        rig.add("victim")
        rig.add("target")

        await rig.publish("target", {"action": "cancel", "task_id": "victim", "published_at_ns": time.time_ns()})
        await rig.settle(1)

        assert rig.cancelled() == {"victim": False, "target": True}

    @pytest.mark.idempotency
    async def test_repeated_signals_land_once(self, rig: _Rig) -> None:
        """Redelivery of the same message is deduplicated; a later, different cancel finds the task already cancelling."""
        session = rig.add("once")
        first = json.dumps({"action": "cancel", "task_id": "once", "published_at_ns": 111})

        await rig.publish("once", first)
        await rig.publish("once", first)
        await rig.publish("once", {"action": "stop", "task_id": "once", "published_at_ns": 222})
        await rig.publish("once", {"action": "cancel", "task_id": "once", "published_at_ns": 333})
        await rig.settle(4)

        assert rig.listener._counters["deduped"] == 1
        assert rig.listener._counters["received"] == 3
        assert rig.hits == {"once": 1}
        # The first signal's action and timestamp are the ones recorded.
        assert (session.pending_signal_action, session.last_signal_published_ns) == ("cancel", 111)
        assert session.cancel_cause().value == "signal_service_cancel"

    async def test_signals_for_tasks_this_process_does_not_run_leave_no_trace(self, rig: _Rig) -> None:
        """Every replica sees every cancel: foreign ids must not accumulate in the dedup map."""
        rig.add("local")

        for n in range(25):
            await rig.publish(f"foreign:{n}", {"action": "cancel", "task_id": f"foreign:{n}", "published_at_ns": n + 1})
        await rig.settle(25)

        assert rig.listener._counters["received"] == 25
        assert rig.listener._last_seen == {}
        assert rig.cancelled() == {"local": False}

    async def test_a_finished_task_is_forgotten_and_a_late_cancel_is_a_no_op(self, rig: _Rig) -> None:
        rig.add("stays")
        session = rig.add("ends")
        await rig.publish("ends", {"action": "pause", "task_id": "ends", "published_at_ns": 1})
        await rig.settle(1)
        assert set(rig.listener._last_seen) == {"ends"}

        await rig.finish("ends")

        assert set(rig.listener._task_refs) == set(rig.listener._task_sessions) == {"stays"}
        assert rig.listener._last_seen == {}

        await rig.publish("ends", {"action": "cancel", "task_id": "ends", "published_at_ns": 2})
        await rig.settle(2)
        assert session.pending_signal_action == ""  # ruff: ignore[compare-to-empty-string]
        assert rig.cancelled()["stays"] is False

    async def test_a_cancel_reaching_a_task_that_just_ended_is_not_dispatched(self, rig: _Rig) -> None:
        """A task that ended but is still registered is not cancelled.

        Between a task's end and its done-callback it is still registered: ``dispatch_signal``
        returns ``False`` for an already-done task and records nothing on its session.
        """
        ended = asyncio.create_task(asyncio.sleep(0), name="ended_main")
        await ended
        session = SdkStack.session("ended")
        rig.listener.register("ended", session, ended)  # its done-callback is only scheduled

        dispatched = rig.listener.dispatch_signal(
            "ended", {"action": "cancel", "published_at_ns": 7}, '{"action": "cancel", "published_at_ns": 7}'
        )
        await asyncio.sleep(0)

        assert dispatched is False
        assert (session.pending_signal_action, session.last_signal_published_ns) == ("", 0)
        assert session.cancel_cause().value == "unknown"
        assert "ended" not in rig.listener._task_refs


@pytest.mark.wire
class TestPayloadsFromAPeer:
    """Anything can be published on ``signal_ch:*``; none of it may cost the next real cancel."""

    @pytest.mark.parametrize(
        "payload",
        ["not json", "", "{", b"\xff\xfe".decode("latin-1")],
        ids=["text", "empty", "truncated-json", "binary"],
    )
    async def test_undecodable_payload_is_skipped_and_the_next_cancel_lands(self, rig: _Rig, payload: str) -> None:
        rig.add("peer")

        await rig.publish("peer", payload)
        await rig.publish("peer", {"action": "cancel", "task_id": "peer", "published_at_ns": time.time_ns()})
        await rig.settle(1)

        assert rig.cancelled() == {"peer": True}
        assert rig.listener._counters["restarts"] == 0

    @pytest.mark.parametrize(
        "payload",
        ["[1]", '"cancel"', "null", "42", '{"action": 5}', '{"action": "pause", "published_at_ns": "soon"}'],
        ids=["array", "string", "null", "number", "action-not-a-string", "timestamp-not-a-number"],
    )
    async def test_valid_json_of_the_wrong_shape_is_skipped_and_the_next_cancel_lands(
        self, rig: _Rig, payload: str
    ) -> None:
        rig.add("peer")

        # Published on another task's channel: a stranger's malformed message must not blind this task.
        await rig.publish("someone-else", payload)
        await rig.publish("peer", {"action": "cancel", "task_id": "peer", "published_at_ns": time.time_ns()})
        await rig.settle(2)
        await asyncio.sleep(0.3)

        assert rig.listener._counters["restarts"] == 0
        assert rig.cancelled() == {"peer": True}


@pytest.mark.validation
class TestRegistration:
    async def test_register_before_start_is_refused(self, redis_client: RedisClient) -> None:
        listener = SharedRedisListener(redis_client)
        session = SdkStack.session("early")
        task = asyncio.create_task(asyncio.sleep(0))

        with pytest.raises(RuntimeError, match=r"register called before start\(\)"):
            listener.register("early", session, task)

        await task
        assert listener._task_refs == {}
        assert listener._task_sessions == {}

    async def test_registration_is_capped_and_a_finished_task_frees_its_place(
        self, rig: _Rig, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_SIGNAL_MAX_TASKS", "2")
        Knobs.reload()
        rig.add("a")
        rig.add("b")

        with pytest.raises(RuntimeError, match=r"max tasks \(2\) exceeded"):
            rig.add("c")
        assert set(rig.listener._task_refs) == set(rig.listener._task_sessions) == {"a", "b"}

        await rig.finish("a")
        rig.add("d")

        assert set(rig.listener._task_refs) == {"b", "d"}


@pytest.mark.lifecycle
class TestSubscription:
    async def test_one_server_side_pattern_whatever_the_number_of_tasks(
        self, rig: _Rig, redis_client: RedisClient
    ) -> None:
        for n in range(12):
            rig.add(f"many:{n}")

        assert await redis_client._client.pubsub_numpat() == 1
        assert await redis_client._client.pubsub_channels() == []
        assert rig.listener._counters["subscribed"] == 12

    async def test_close_unsubscribes_forgets_every_task_and_a_new_start_serves_again(
        self, rig: _Rig, redis_client: RedisClient
    ) -> None:
        rig.add("before")
        await rig.listener.close()

        assert await redis_client._client.pubsub_numpat() == 0
        assert rig.listener._listen_task is None
        assert (rig.listener._task_refs, rig.listener._task_sessions, rig.listener._last_seen) == ({}, {}, {})

        await rig.listener.start()
        session = rig.add("after")
        await rig.publish("before", {"action": "cancel", "task_id": "before", "published_at_ns": 1})
        await rig.publish("after", {"action": "cancel", "task_id": "after", "published_at_ns": 2})
        await rig.settle(2)

        assert await redis_client._client.pubsub_numpat() == 1
        assert rig.cancelled() == {"before": False, "after": True}
        assert session.pending_signal_action == "cancel"

    @pytest.mark.regression
    async def test_a_killed_pubsub_connection_is_replaced_and_cancels_land_again(
        self, rig: _Rig, redis_client: RedisClient
    ) -> None:
        rig.add("survivor")
        listen_task = rig.listener._listen_task

        assert int(await redis_client._client.execute_command("CLIENT", "KILL", "TYPE", "pubsub")) == 1
        for _ in range(150):
            if await redis_client._client.pubsub_numpat() == 1:
                break
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.2)
        await rig.publish("survivor", {"action": "cancel", "task_id": "survivor", "published_at_ns": time.time_ns()})
        await rig.settle(1)

        assert rig.cancelled() == {"survivor": True}
        assert rig.listener._listen_task is listen_task  # the loop recovered; it was not respawned
        assert await redis_client._client.pubsub_numpat() == 1

    async def test_task_churn_leaves_the_loop_and_the_subscription_in_place(
        self, rig: _Rig, redis_client: RedisClient
    ) -> None:
        listen_task = rig.listener._listen_task
        for n in range(40):
            session = SdkStack.session(f"churn:{n}")
            task = asyncio.create_task(asyncio.sleep(0), name=f"churn:{n}_main")
            rig.listener.register(f"churn:{n}", session, task)
            await task
        await asyncio.sleep(0)

        assert rig.listener._task_refs == {}
        assert rig.listener._task_sessions == {}
        assert rig.listener._listen_task is listen_task
        assert not listen_task.done()
        assert await redis_client._client.pubsub_numpat() == 1
        rig.add("after-churn")
        await rig.publish("after-churn", {"action": "stop", "task_id": "after-churn", "published_at_ns": 5})
        await rig.settle(1)
        assert rig.cancelled() == {"after-churn": True}
