"""Races on the signal path: listener start-up, registration, signal bursts and a lost subscription.

Contract: ``SharedRedisListener.start`` is "idempotent under concurrent callers" (one ``PSUBSCRIBE signal_ch:*``
per process); ``register`` raises ``RuntimeError`` before ``start()`` and above ``DIGITALKIN_SIGNAL_MAX_TASKS``
(``docs/operations.md``: "Registering one more task raises ``RuntimeError``"); a ``cancel`` or ``stop`` reaches
the task registered under that id, the first one only (``CLAUDE.md`` Signal Flow, ``docs/gateway_protocol.md``
"Repeated cancels are no-ops"); ``_parse_message`` returns ``None`` for a message that "is not a usable
``signal_ch:`` payload"; the listen loop does an "exponential-backoff retry on transient Redis errors".

Tasks, sessions and modules are the production objects started through ``SingleJobManager``; signals travel
through a pub/sub connection (the only fake) into the listener's own loop.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from typing import TYPE_CHECKING, Any

import pytest

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.services.task_manager.redis_task_manager import RedisTaskManager
from tests.advanced.cross_cutting_support import Pipeline, SignalBus, Waiter

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]


@pytest.fixture
async def pipeline(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Pipeline]:
    async with Pipeline.open(monkeypatch, {"DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "20"}) as opened:
        yield opened


class Parked:
    """Tasks that announce they run, then wait for the test before emitting their own id."""

    def __init__(self, pipeline: Pipeline) -> None:
        self.pipeline = pipeline
        self.release = asyncio.Event()
        self.running: dict[str, asyncio.Event] = {}

    async def _script(self, context: Any) -> None:
        self.running[context.session.job_id].set()
        await self.release.wait()
        await self.pipeline.emit(context, f"done by {context.session.job_id}")

    async def start(self, *task_ids: str) -> None:
        for task_id in task_ids:
            self.running[task_id] = asyncio.Event()
            await self.pipeline.run(task_id, self._script)
        await asyncio.gather(*(self.running[task_id].wait() for task_id in task_ids))

    async def ended(self, *task_ids: str) -> None:
        tasks = self.pipeline.manager.tasks
        await Waiter.until(lambda: not any(t in tasks for t in task_ids), what=f"tasks {task_ids} to end")
        for _ in range(5):
            await asyncio.sleep(0)

    async def finish(self, *task_ids: str) -> None:
        """Let the parked tasks complete on their own and check each one did."""
        self.release.set()
        await self.ended(*task_ids)
        for task_id in task_ids:
            assert self.pipeline.protocols(task_id) == ["cross_cutting_out", "stream.end"], task_id
            assert self.pipeline.frames[task_id][0]["root"]["value"] == f"done by {task_id}"


@pytest.mark.concurrency
@pytest.mark.idempotency
class TestListenerStart:
    """One subscription per process, whoever starts the listener and however many times."""

    async def test_concurrent_starts_open_a_single_subscription(self) -> None:
        bus = SignalBus()
        listener = SharedRedisListener(bus)  # type: ignore[arg-type]
        try:
            await asyncio.gather(*(listener.start() for _ in range(8)))
            await listener.start()

            assert bus.psubscribe_calls == 1
            assert [subscription.patterns for subscription in bus.subscriptions] == [["signal_ch:*"]]
        finally:
            await listener.close()

        assert bus.live == []
        assert bus.subscriptions[0].closed

    async def test_closed_listener_starts_again_on_a_fresh_subscription(self) -> None:
        bus = SignalBus()
        listener = SharedRedisListener(bus)  # type: ignore[arg-type]
        await listener.start()
        await listener.close()

        await asyncio.gather(listener.start(), listener.start())

        try:
            assert bus.psubscribe_calls == 2
            assert [subscription.closed for subscription in bus.subscriptions] == [True, False]
        finally:
            await listener.close()

    async def test_shared_listener_outlives_every_holder_but_the_last(self, pipeline: Pipeline) -> None:
        parked = Parked(pipeline)
        await parked.start("t-shared")
        second_holder = RedisTaskManager(pipeline.bus)  # type: ignore[arg-type]
        assert SharedRedisListener.singleton_or_none() is pipeline.listener

        await second_holder.close()

        # The job manager still holds the listener: its subscription and registrations are untouched.
        assert pipeline.bus.live == pipeline.bus.subscriptions
        assert pipeline.bus.psubscribe_calls == 1
        await pipeline.bus.signal("t-shared", action="cancel")
        await parked.ended("t-shared")
        assert pipeline.protocols("t-shared") == ["stream.cancelled", "stream.end"]

        await pipeline.manager.stop()
        assert pipeline.bus.live == []
        assert SharedRedisListener.singleton_or_none() is None


@pytest.mark.concurrency
@pytest.mark.edge_case
class TestRegistration:
    """Who is registered decides who can be cancelled."""

    async def test_register_is_refused_while_the_listener_does_not_listen(self, pipeline: Pipeline) -> None:
        parked = Parked(pipeline)
        await parked.start("t-live")
        session, task = pipeline.manager.tasks_sessions["t-live"], pipeline.manager.tasks["t-live"]
        never_started = SharedRedisListener(SignalBus())  # type: ignore[arg-type]
        closed = SharedRedisListener(SignalBus())  # type: ignore[arg-type]
        await closed.start()
        await closed.close()
        payload = {"action": "cancel"}

        for idle in (never_started, closed):
            with pytest.raises(RuntimeError, match=r"^SharedRedisListener\.register called before start\(\)$"):
                idle.register("t-live", session, task)
            assert idle.dispatch_signal("t-live", payload, json.dumps(payload)) is False

        assert (session.pending_signal_action, session.cancelled, task.done()) == ("", False, False)
        await parked.finish("t-live")

    async def test_registration_cap_is_exact_and_a_finished_task_frees_its_place(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = {"DIGITALKIN_SIGNAL_MAX_TASKS": "2", "DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "5"}
        async with Pipeline.open(monkeypatch, env) as pipeline:
            parked = Parked(pipeline)
            await parked.start("t-1", "t-2", "t-over")
            over_session, over_task = pipeline.manager.tasks_sessions["t-over"], pipeline.manager.tasks["t-over"]

            with pytest.raises(RuntimeError, match=r"^SharedRedisListener: max tasks \(2\) exceeded$"):
                pipeline.listener.register("t-over", over_session, over_task)
            await pipeline.bus.signal("t-over", action="cancel", task_id="t-over")
            # A task refused by the cap is not cancelled by a signal for its id.
            assert (over_task.done(), over_session.pending_signal_action) == (False, "")

            # One registered task ends: its place is free again, and the cancel that found nobody the first
            # time is not mistaken for a duplicate when it is sent again unchanged.
            await pipeline.bus.signal("t-1", action="cancel", task_id="t-1")
            await parked.ended("t-1")
            pipeline.listener.register("t-over", over_session, over_task)
            await pipeline.bus.signal("t-over", action="cancel", task_id="t-over")
            await parked.ended("t-over")

            assert pipeline.protocols("t-over") == ["stream.cancelled", "stream.end"]
            assert pipeline.protocols("t-1") == ["stream.cancelled", "stream.end"]
            await parked.finish("t-2")

    async def test_task_registered_after_it_ended_is_not_dispatched_to(self, pipeline: Pipeline) -> None:
        parked = Parked(pipeline)
        await parked.start("t-ended")
        session, task = pipeline.manager.tasks_sessions["t-ended"], pipeline.manager.tasks["t-ended"]
        await parked.finish("t-ended")
        assert task.done()
        payload = {"action": "cancel", "task_id": "t-ended"}

        # Registered while already done, its unregister callback has not run yet: the listener still holds it.
        pipeline.listener.register("t-ended", session, task)
        answered = pipeline.listener.dispatch_signal("t-ended", payload, json.dumps(payload))

        # ``dispatch_signal`` returns "False on dedup or already-done task", and the ended session keeps its outcome.
        assert answered is False
        assert (session.pending_signal_action, session.cancelled, session.status) == ("", False, "completed")
        await asyncio.sleep(0)
        assert pipeline.listener.dispatch_signal("t-ended", payload, json.dumps(payload) + " ") is False
        assert pipeline.protocols("t-ended") == ["cross_cutting_out", "stream.end"]

    async def test_identical_cancel_reaches_a_later_run_of_the_same_id(self, pipeline: Pipeline) -> None:
        parked = Parked(pipeline)
        await parked.start("t-again")
        await pipeline.bus.signal("t-again", action="cancel", task_id="t-again")
        await parked.ended("t-again")
        first_run = pipeline.frames.pop("t-again")

        await parked.start("t-again")
        await pipeline.bus.signal("t-again", action="cancel", task_id="t-again")
        await parked.ended("t-again")

        assert [frame["root"]["protocol"] for frame in first_run] == ["stream.cancelled", "stream.end"]
        assert pipeline.protocols("t-again") == ["stream.cancelled", "stream.end"]

    async def test_finished_task_does_not_unregister_its_successor_with_the_same_id(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with Pipeline.open(monkeypatch, {"DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "1"}) as pipeline:
            first_release, second_running, second_release = asyncio.Event(), asyncio.Event(), asyncio.Event()

            async def first(_context: Any) -> None:
                await first_release.wait()

            async def second(_context: Any) -> None:
                second_running.set()
                await second_release.wait()

            _, first_task = await pipeline.run("t-same", first)
            # The same id is started again while the first run still holds the only slot: it queues.
            module, setup_data, callback = await pipeline.preload("t-same")
            queued = asyncio.create_task(pipeline.start("t-same", module, setup_data, callback))
            await asyncio.sleep(0.01)
            pipeline.scripts["t-same"] = second
            first_release.set()
            await queued
            await second_running.wait()
            await pipeline.finished(first_task)
            second_task = pipeline.manager.tasks["t-same"]
            assert second_task is not first_task
            try:
                await pipeline.bus.signal("t-same", action="cancel", task_id="t-same")
                await asyncio.wait({second_task}, timeout=0.5)

                assert second_task.done(), "the cancel never reached the running task"
                assert pipeline.protocols("t-same") == ["stream.end", "stream.cancelled", "stream.end"]
            finally:
                second_release.set()
                with contextlib.suppress(asyncio.CancelledError):
                    await second_task


@pytest.mark.concurrency
class TestSignalBursts:
    """Many signals queued at once are each routed to their own task, once."""

    async def test_burst_cancels_exactly_the_addressed_tasks_once_each(self, pipeline: Pipeline) -> None:
        parked = Parked(pipeline)
        names = [f"t-{index}" for index in range(12)]
        await parked.start(*names)
        targets = ["t-3", "t-7", "t-11"]

        # Everything below is queued on the connection before the listener handles any of it.
        for round_number in range(3):
            for target in targets:
                await pipeline.bus.publish(
                    f"signal_ch:{target}", json.dumps({"action": "cancel", "task_id": target, "round": round_number})
                )
            await pipeline.bus.publish("signal_ch:t-unknown", json.dumps({"action": "cancel", "round": round_number}))
            await pipeline.bus.publish("signal_ch:t-5", json.dumps({"action": "start", "round": round_number}))
        await pipeline.bus.settled()
        await parked.ended(*targets)

        survivors = [name for name in names if name not in targets]
        assert sorted(pipeline.manager.tasks) == sorted(survivors)
        assert {name: pipeline.protocols(name) for name in targets} == {
            key: ["stream.cancelled", "stream.end"] for key in targets
        }
        await parked.finish(*survivors)

    async def test_cancel_sent_through_the_job_manager_reaches_its_task_only(self, pipeline: Pipeline) -> None:
        parked = Parked(pipeline)
        await parked.start("t-a", "t-b")

        sent = await pipeline.manager.send_signal("t-b", "missions:m1", "cancel", {"why": "user"})
        unknown = await pipeline.manager.send_signal("t-missing", "missions:m1", "cancel", {})
        await pipeline.bus.settled()
        await parked.ended("t-b")

        assert (sent, unknown) == (True, False)
        assert [channel for channel, _ in pipeline.bus.published] == ["signal_ch:t-b"]
        published = json.loads(pipeline.bus.published[0][1])
        assert isinstance(published.pop("timestamp"), str)
        assert published == {
            "task_id": "t-b",
            "mission_id": "missions:m1",
            "setup_id": "setups:s1",
            "setup_version_id": "setup_versions:v1",
            "action": "cancel",
            "payload": {"why": "user"},
        }
        assert pipeline.protocols("t-b") == ["stream.cancelled", "stream.end"]
        assert pipeline.frames["t-b"][0]["root"]["reason"] == "signal_service_cancel"
        await parked.finish("t-a")


@pytest.mark.edge_case
class TestUnusableMessages:
    """What arrives on the connection is not always a signal for a task of this process."""

    async def test_foreign_and_malformed_messages_are_skipped_and_the_next_signal_still_lands(
        self, pipeline: Pipeline
    ) -> None:
        parked = Parked(pipeline)
        await parked.start("t-1", "t-2")
        cancel = json.dumps({"action": "cancel"}).encode()
        noise: list[dict[str, Any]] = [
            {"type": "psubscribe", "pattern": None, "channel": b"signal_ch:*", "data": 1},
            {"type": "pong", "pattern": None, "channel": None, "data": b""},
            {"type": "pmessage", "pattern": b"signal_ch:*", "channel": b"other_ch:t-1", "data": cancel},
            {"type": "pmessage", "pattern": b"signal_ch:*", "channel": b"signal_ch:t-1:child", "data": cancel},
            {"type": "pmessage", "pattern": b"signal_ch:*", "channel": b"signal_ch:", "data": cancel},
            {"type": "pmessage", "pattern": b"signal_ch:*", "channel": b"signal_ch:t-1", "data": b"{not json"},
            {"type": "pmessage", "pattern": b"signal_ch:*", "channel": b"signal_ch:t-1", "data": b""},
            {"type": "pmessage", "pattern": b"signal_ch:*", "channel": b"signal_ch:t-1", "data": b"{}"},
            {"type": "pmessage", "pattern": b"signal_ch:*", "channel": b"signal_ch:t-1", "data": b'{"action": ""}'},
        ]

        for message in noise:
            assert pipeline.bus.deliver(message) == 1
        await pipeline.bus.settled()

        assert sorted(pipeline.manager.tasks) == ["t-1", "t-2"]
        assert {name: s.pending_signal_action for name, s in pipeline.manager.tasks_sessions.items()} == {
            "t-1": "",
            "t-2": "",
        }
        # A client created with ``decode_responses=True`` hands out ``str``; a plain SUBSCRIBE says "message".
        pipeline.bus.deliver({"type": "message", "pattern": None, "channel": "signal_ch:t-1", "data": cancel.decode()})
        await pipeline.bus.settled()
        await parked.ended("t-1")

        assert pipeline.protocols("t-1") == ["stream.cancelled", "stream.end"]
        assert pipeline.bus.psubscribe_calls == 1, "the listener dropped its subscription over a message it skipped"
        await parked.finish("t-2")

    @pytest.mark.parametrize("payload", [b"null", b"[]", b'"cancel"', b"7", b"\xff\xfe"])
    async def test_payload_that_is_not_a_json_object_is_skipped_like_invalid_json(
        self, pipeline: Pipeline, payload: bytes
    ) -> None:
        parked = Parked(pipeline)
        await parked.start("t-1", "t-2")
        task = pipeline.manager.tasks["t-2"]
        try:
            pipeline.bus.deliver({
                "type": "pmessage",
                "pattern": b"signal_ch:*",
                "channel": b"signal_ch:t-1",
                "data": payload,
            })
            await pipeline.bus.settled()
            await pipeline.bus.publish("signal_ch:t-2", json.dumps({"action": "cancel"}))
            await asyncio.wait({task}, timeout=0.3)

            assert task.done(), "the cancel published right after the unusable payload never reached its task"
            assert pipeline.bus.psubscribe_calls == 1
            assert "t-1" in pipeline.manager.tasks
        finally:
            parked.release.set()
            await asyncio.wait({task}, timeout=1.0)


@pytest.mark.chaos
class TestSubscriptionLoss:
    """The pub/sub connection breaks: the listener subscribes again by itself and forgets nobody."""

    async def test_listener_resubscribes_after_a_connection_error_and_keeps_its_registrations(
        self, pipeline: Pipeline
    ) -> None:
        parked = Parked(pipeline)
        await parked.start("t-before", "t-bystander")
        broken = pipeline.bus.subscriptions[0]
        broken.failures.append(ConnectionError("Connection closed by server."))
        await pipeline.bus.publish("signal_ch:t-noise", json.dumps({"action": "start"}))
        await Waiter.until(lambda: broken.closed, what="the broken subscription to be closed")

        # The listener is between two subscriptions: tasks keep starting and registering meanwhile.
        await parked.start("t-during")
        await Waiter.until(lambda: len(pipeline.bus.live) == 1, what="the listener to subscribe again")
        await pipeline.bus.signal("t-before", action="cancel", task_id="t-before")
        await pipeline.bus.signal("t-during", action="cancel", task_id="t-during")
        await parked.ended("t-before", "t-during")

        assert pipeline.bus.psubscribe_calls == 2
        assert pipeline.bus.live == [pipeline.bus.subscriptions[1]]
        assert pipeline.protocols("t-before") == ["stream.cancelled", "stream.end"]
        assert pipeline.protocols("t-during") == ["stream.cancelled", "stream.end"]
        await parked.finish("t-bystander")

    async def test_listener_keeps_retrying_while_redis_refuses_the_subscription(self, pipeline: Pipeline) -> None:
        parked = Parked(pipeline)
        await parked.start("t-patient")
        broken = pipeline.bus.subscriptions[0]
        pipeline.bus.refuse_subscribe = ConnectionError("Error 111 connecting to redis:6379. Connection refused.")
        broken.failures.append(ConnectionError("Connection closed by server."))
        await pipeline.bus.publish("signal_ch:t-noise", json.dumps({"action": "start"}))

        # The first subscription plus at least two refused attempts.
        await Waiter.until(lambda: pipeline.bus.psubscribe_calls >= 3, what="two refused subscription attempts")
        assert pipeline.bus.live == []
        pipeline.bus.refuse_subscribe = None
        await Waiter.until(lambda: len(pipeline.bus.live) == 1, what="the listener to subscribe again")

        await pipeline.bus.signal("t-patient", action="cancel", task_id="t-patient")
        await parked.ended("t-patient")
        assert pipeline.protocols("t-patient") == ["stream.cancelled", "stream.end"]
        assert pipeline.bus.live == [pipeline.bus.subscriptions[-1]]
