"""``SharedRedisListener`` end to end over a real pub/sub (fakeredis), hermetic.

Publisher side is what the gateway and ``RedisTaskManager`` do: ``PUBLISH signal_ch:{task_id} <json>``.
Receiver side is the production listener, its real listen loop, real ``TaskSession`` objects and
real asyncio tasks. Contract (``redis_signal.py``, ``docs/gateway_protocol.md`` "SendSignal"): one
``PSUBSCRIBE signal_ch:*`` per process, the channel names the task, only the first cancel/stop
lands, ``invalidate_*`` never touches a task, and a bad payload is dropped without losing the
subscription. Direct ``dispatch_signal`` decision tables live in ``test_redis_signal.py``.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import TYPE_CHECKING, Any

import pytest

pytest.importorskip("fakeredis")

import fakeredis
from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.models.core.task_monitor import CancellationReason
from tests.core.redis.redis_harness import RedisHarness
from tests.services.storage.storage_backend import SdkLogTap

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient
    from digitalkin.core.task_manager.task_session import TaskSession

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(15)]


class Bench:
    """Registers real tasks on a listener and publishes like the gateway does."""

    def __init__(self, client: RedisClient, listener: SharedRedisListener) -> None:
        self.client = client
        self.listener = listener
        self.tasks: dict[str, asyncio.Task[None]] = {}
        self.sessions: dict[str, TaskSession] = {}

    def run(self, *task_ids: str) -> None:
        """Start one long-running task per id and register it."""
        for task_id in task_ids:
            self.sessions[task_id] = RedisHarness.session(task_id)
            self.tasks[task_id] = asyncio.create_task(asyncio.sleep(30), name=task_id)
            self.listener.register(task_id, self.sessions[task_id], self.tasks[task_id])

    async def publish(self, task_id: str, payload: Any) -> int:
        """PUBLISH ``payload`` (JSON-encoded unless already str/bytes) on the task's channel.

        Returns:
            Number of receivers Redis reports.
        """
        raw = payload if isinstance(payload, (str, bytes)) else json.dumps(payload)
        return await self.client.publish(f"signal_ch:{task_id}", raw)

    async def cancelled(self, task_id: str, timeout: float = 2.0) -> bool:
        """Wait for the task to be cancelled.

        Returns:
            Whether it was cancelled within ``timeout``.
        """
        await RedisHarness.until(self.tasks[task_id].done, timeout)
        return self.tasks[task_id].cancelled()

    def state(self) -> dict[str, tuple[bool, str, int]]:
        """Observable outcome per task.

        Returns:
            ``{task_id: (task done, pending_signal_action, last_signal_published_ns)}``.
        """
        return {
            task_id: (
                task.done(),
                self.sessions[task_id].pending_signal_action,
                self.sessions[task_id].last_signal_published_ns,
            )
            for task_id, task in self.tasks.items()
        }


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
async def bench(client: RedisClient) -> AsyncGenerator[Bench, None]:
    listener = SharedRedisListener(client)
    await listener.start()
    b = Bench(client, listener)
    yield b
    await RedisHarness.reap(*b.tasks.values())
    await listener.close()


@pytest.mark.lifecycle
class TestCancelDelivery:
    """A published cancel/stop reaches exactly the task named by the channel."""

    @pytest.mark.parametrize(
        ("action", "cause"),
        [
            ("cancel", CancellationReason.SIGNAL_SERVICE_CANCEL),
            ("stop", CancellationReason.SIGNAL_SERVICE_STOP),
        ],
    )
    async def test_only_the_addressed_task_is_cancelled_and_its_session_records_why(
        self, bench: Bench, action: str, cause: CancellationReason
    ) -> None:
        bench.run("t1", "t2", "t3")

        assert (
            await bench.publish("t2", {"action": action, "task_id": "t2", "published_at_ns": 1_700_000_000_123_456_789})
            == 1
        )

        assert await bench.cancelled("t2")
        assert bench.state() == {
            "t1": (False, "", 0),
            "t2": (True, action, 1_700_000_000_123_456_789),
            "t3": (False, "", 0),
        }
        assert bench.sessions["t2"].cancel_cause() is cause
        assert bench.sessions["t1"].cancel_cause() is CancellationReason.UNKNOWN
        assert bench.listener._counters == {
            "received": 1,
            "deduped": 0,
            "restarts": 0,
            "subscribed": 3,
            "invalidated": 0,
        }

    async def test_the_process_holds_one_subscription_however_many_tasks_run(self, bench: Bench) -> None:
        assert await bench.publish("nobody", {"action": "ping"}) == 1
        bench.run("t1", "t2", "t3")

        assert await bench.publish("t1", {"action": "ping", "n": 1}) == 1
        assert await bench.client._client.pubsub_numpat() == 1

    async def test_the_channel_suffix_is_the_whole_task_id(self, bench: Bench) -> None:
        bench.run("a", "a:b", "a:b:c", "a*", "tâche-é")

        await bench.publish("a:b", {"action": "cancel", "published_at_ns": 5})
        await bench.publish("a*", {"action": "cancel", "published_at_ns": 6})
        await bench.publish("tâche-é", {"action": "cancel", "published_at_ns": 7})

        assert await bench.cancelled("tâche-é")
        assert bench.state() == {
            "a": (False, "", 0),
            "a:b": (True, "cancel", 5),
            "a:b:c": (False, "", 0),
            "a*": (True, "cancel", 6),
            "tâche-é": (True, "cancel", 7),
        }

    async def test_the_channel_routes_the_signal_not_the_task_id_inside_the_payload(self, bench: Bench) -> None:
        bench.run("t1", "t2")

        await bench.publish("t1", {"action": "cancel", "task_id": "t2", "published_at_ns": 9})

        assert await bench.cancelled("t1")
        assert bench.state() == {"t1": (True, "cancel", 9), "t2": (False, "", 0)}

    @pytest.mark.parametrize("channel", ["signal_chx:t1", "signal_ch", "SIGNAL_CH:t1", "task:t1:signal_ch:t1"])
    async def test_channels_outside_the_pattern_have_no_receiver(self, bench: Bench, channel: str) -> None:
        bench.run("t1")

        assert await bench.client.publish(channel, json.dumps({"action": "cancel"})) == 0
        await asyncio.sleep(0.05)

        assert bench.state() == {"t1": (False, "", 0)}
        assert bench.listener._counters["received"] == 0

    async def test_a_cancel_published_before_registration_is_not_replayed_but_a_retransmission_lands(
        self, bench: Bench
    ) -> None:
        payload = {"action": "cancel", "task_id": "late", "published_at_ns": 11}

        assert await bench.publish("late", payload) == 1
        assert await RedisHarness.until(lambda: bench.listener._counters["received"] == 1)
        bench.run("late")
        await asyncio.sleep(0.05)
        # Pub/sub keeps nothing: this is why ModuleRunner also checks the cancel:{id} tombstone.
        assert bench.state() == {"late": (False, "", 0)}

        await bench.publish("late", payload)

        assert await bench.cancelled("late"), "the early copy must not have been remembered as a duplicate"
        assert bench.listener._counters["deduped"] == 0

    async def test_repeated_cancels_are_no_ops(self, bench: Bench) -> None:
        bench.run("t1", "t2")
        cancels: list[int] = []

        async def resisting() -> None:
            while True:
                try:
                    await asyncio.sleep(30)
                except asyncio.CancelledError:
                    cancels.append(len(cancels) + 1)
                    if len(cancels) > 4:
                        raise

        bench.tasks["slow"] = asyncio.create_task(resisting(), name="slow")
        bench.sessions["slow"] = RedisHarness.session("slow")
        bench.listener.register("slow", bench.sessions["slow"], bench.tasks["slow"])

        for ns in (21, 22, 23):
            await bench.publish("slow", {"action": "cancel", "task_id": "slow", "published_at_ns": ns})
        await bench.publish("slow", {"action": "stop", "task_id": "slow", "published_at_ns": 24})
        await bench.publish("t2", {"action": "ping"})
        assert await RedisHarness.until(lambda: bench.listener._counters["received"] == 5)
        await asyncio.sleep(0.02)

        try:
            assert cancels == [1], "docs: 'Repeated cancels are no-ops' — the task is interrupted once"
            assert bench.state()["slow"] == (False, "cancel", 21)
            assert bench.sessions["slow"].cancel_cause() is CancellationReason.SIGNAL_SERVICE_CANCEL
        finally:
            cancels.extend([0] * 4)  # let the teardown cancel go through

    async def test_an_identical_payload_delivered_twice_is_dispatched_once(self, bench: Bench) -> None:
        bench.run("t1", "t2")
        raw = json.dumps({"action": "ping", "task_id": "t1", "published_at_ns": 31})

        await bench.publish("t1", raw)
        await bench.publish("t1", raw)
        await bench.publish("t2", raw)

        assert await RedisHarness.until(lambda: sum(bench.listener._counters[k] for k in ("received", "deduped")) == 3)
        assert bench.listener._counters == {
            "received": 2,
            "deduped": 1,
            "restarts": 0,
            "subscribed": 2,
            "invalidated": 0,
        }
        assert bench.state() == {"t1": (False, "", 0), "t2": (False, "", 0)}


@pytest.mark.concurrency
class TestTwoProcessesOneRedis:
    """Every process receives every signal; only the one running the task acts."""

    async def test_only_the_owning_listener_cancels(self, client: RedisClient) -> None:
        owner, bystander = SharedRedisListener(client), SharedRedisListener(client)
        await owner.start()
        await bystander.start()
        owned, foreign = Bench(client, owner), Bench(client, bystander)
        try:
            owned.run("t1")
            foreign.run("t2")

            assert await owned.publish("t1", {"action": "cancel", "task_id": "t1", "published_at_ns": 41}) == 2

            assert await owned.cancelled("t1")
            assert await RedisHarness.until(lambda: bystander._counters["received"] == 1)
            assert owned.state() == {"t1": (True, "cancel", 41)}
            assert foreign.state() == {"t2": (False, "", 0)}
            assert bystander._last_seen == {}
        finally:
            await RedisHarness.reap(*owned.tasks.values(), *foreign.tasks.values())
            await owner.close()
            await bystander.close()

    async def test_invalidate_broadcast_reaches_other_processes_and_skips_its_origin(self, client: RedisClient) -> None:
        listener = SharedRedisListener(client)
        calls: list[tuple[str, str]] = []

        async def invalidator(scope: str, setup_id: str) -> None:  # ruff: ignore[unused-async]
            calls.append((scope, setup_id))

        listener.set_cache_invalidator(invalidator)
        await listener.start()
        bench = Bench(client, listener)
        try:
            bench.run("t1")
            await bench.publish(
                "_global_",
                {
                    "action": "invalidate_tools",
                    "setup_id": "setups:own",
                    "published_at_ns": 51,
                    "origin": SharedRedisListener.PROCESS_ID,
                },
            )
            await bench.publish(
                "_global_",
                {
                    "action": "invalidate_tools",
                    "setup_id": "setups:42",
                    "published_at_ns": 52,
                    "origin": "0" * 32,
                },
            )
            await bench.publish(
                "_global_",
                {
                    "action": "invalidate_setup",
                    "setup_id": "setups:43",
                    "published_at_ns": 53,
                    "origin": "f" * 32,
                },
            )

            assert await RedisHarness.until(lambda: len(calls) == 2)
            await asyncio.sleep(0.02)
            assert calls == [("TOOLS", "setups:42"), ("SETUP", "setups:43")]
            assert bench.state() == {"t1": (False, "", 0)}
            assert listener._counters == {"received": 3, "deduped": 0, "restarts": 0, "subscribed": 1, "invalidated": 2}
        finally:
            await RedisHarness.reap(*bench.tasks.values())
            await listener.close()


@pytest.mark.wire
class TestPeerPayloads:
    """Payloads this SDK never publishes: dropped, and the subscription survives for the next cancel."""

    @staticmethod
    async def _poison_then_cancel(bench: Bench, poison: str | bytes) -> None:
        bench.run("t1")
        with SdkLogTap() as log:
            await bench.publish("t1", poison)
            await bench.publish("t1", {"action": "cancel", "task_id": "t1", "published_at_ns": 61})

            assert await bench.cancelled("t1", timeout=0.5), "the cancel right behind a bad payload was lost"
        # A peer payload is logged by its size, never its content.
        size = len(poison)
        assert [line for line in log.messages(logging.WARNING) if "SIGNAL-UNUSABLE-PAYLOAD-DROPPED" in line] == [
            f"[VALIDATE SIGNAL-UNUSABLE-PAYLOAD-DROPPED] unusable signal dropped: task_id=t1, payload size {size}"
        ]
        assert bench.state() == {"t1": (True, "cancel", 61)}
        assert bench.listener._counters["restarts"] == 0, "a bad payload is not a Redis outage"

    @pytest.mark.parametrize(
        "poison",
        [
            pytest.param("{not json", id="truncated-json"),
            pytest.param("", id="empty"),
            pytest.param("cancel", id="bare-word"),
            pytest.param('{"action": "cancel"', id="unterminated-object"),
        ],
    )
    async def test_unparseable_payload_is_dropped(self, bench: Bench, poison: str) -> None:
        await self._poison_then_cancel(bench, poison)

    @pytest.mark.parametrize(
        "poison",
        [
            pytest.param("[1, 2]", id="json-array"),
            pytest.param("null", id="json-null"),
            pytest.param('"cancel"', id="json-string"),
            pytest.param("7", id="json-number"),
            pytest.param('{"action": null}', id="action-null"),
            pytest.param('{"action": 5}', id="action-number"),
            pytest.param('{"action": "ping", "published_at_ns": "soon"}', id="published-at-not-a-number"),
            pytest.param(b"\xff\xfe\x00", id="not-utf8"),
        ],
    )
    async def test_well_formed_but_unusable_payload_is_dropped(self, bench: Bench, poison: str | bytes) -> None:
        await self._poison_then_cancel(bench, poison)

    async def test_unknown_fields_and_missing_timestamp_do_not_block_a_cancel(self, bench: Bench) -> None:
        bench.run("t1", "t2")

        await bench.publish("t1", {"action": "cancel", "reason": "user", "v": 2, "extra": {"nested": [1]}})
        await bench.publish("t2", {"action": "cancel", "published_at_ns": None})

        assert await bench.cancelled("t1")
        assert await bench.cancelled("t2")
        assert bench.state() == {"t1": (True, "cancel", 0), "t2": (True, "cancel", 0)}


@pytest.mark.chaos
class TestReconnect:
    """A failing pub/sub connection is replaced; signals published after the re-subscribe are delivered."""

    async def test_listener_resubscribes_after_a_connection_error(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        handed_out: list[Any] = []
        closed: list[Any] = []
        real_pubsub = client.pubsub

        def tracking_pubsub() -> Any:
            ps = real_pubsub()
            real_get, real_aclose = ps.get_message, ps.aclose
            failures = iter([] if handed_out else [RedisConnectionError("Connection closed by server.")])

            async def flaky_get_message(**kwargs: Any) -> Any:
                for error in failures:
                    raise error
                return await real_get(**kwargs)

            async def recording_aclose() -> None:
                closed.append(ps)
                await real_aclose()

            ps.get_message, ps.aclose = flaky_get_message, recording_aclose
            handed_out.append(ps)
            return ps

        monkeypatch.setattr(client, "pubsub", tracking_pubsub)
        listener = SharedRedisListener(client)
        await listener.start()
        bench = Bench(client, listener)
        try:
            bench.run("t1", "t2")
            assert await RedisHarness.until(lambda: listener._counters["restarts"] == 1 and len(handed_out) == 2)
            assert await RedisHarness.until(lambda: listener._pubsub is handed_out[1] and bool(handed_out[1].patterns))

            assert closed == [handed_out[0]], "the broken connection is closed before a new one is opened"

            assert await bench.publish("t2", {"action": "cancel", "task_id": "t2", "published_at_ns": 71}) >= 1

            assert await bench.cancelled("t2")
            assert bench.state() == {"t1": (False, "", 0), "t2": (True, "cancel", 71)}
            assert listener._counters == {"received": 1, "deduped": 0, "restarts": 1, "subscribed": 2, "invalidated": 0}
            assert list(listener._task_refs) == ["t1"], (
                "registrations survive the reconnect; the finished task is dropped"
            )
        finally:
            await RedisHarness.reap(*bench.tasks.values())
            await listener.close()


@pytest.mark.lifecycle
class TestSubscriptionLifetime:
    """start / close / ref-counted release, observed from the publisher's receiver count."""

    async def test_concurrent_starts_subscribe_once(self, client: RedisClient, monkeypatch: pytest.MonkeyPatch) -> None:
        handed_out: list[Any] = []
        real_pubsub = client.pubsub

        def networked_pubsub() -> Any:
            # fakeredis answers PSUBSCRIBE without yielding; a real one waits on the socket, which is
            # where a second concurrent start() slips past an unguarded check.
            ps = real_pubsub()
            real_psubscribe = ps.psubscribe

            async def slow_psubscribe(*patterns: str) -> Any:
                await asyncio.sleep(0.02)
                return await real_psubscribe(*patterns)

            ps.psubscribe = slow_psubscribe
            handed_out.append(ps)
            return ps

        monkeypatch.setattr(client, "pubsub", networked_pubsub)
        listener = SharedRedisListener(client)
        try:
            await asyncio.gather(listener.start(), listener.start(), listener.start())
            await listener.start()

            assert len(handed_out) == 1, "one PubSub connection per process"
            assert await client.publish("signal_ch:x", json.dumps({"action": "ping"})) == 1
            assert await client._client.pubsub_numpat() == 1
        finally:
            await listener.close()

    async def test_close_unsubscribes_forgets_tasks_and_leaves_them_running(self, bench: Bench) -> None:
        bench.run("t1", "t2")
        pool = bench.client._client.connection_pool
        assert len(pool._in_use_connections) == 1, "the subscription holds one connection of the default pool"

        await bench.listener.close()
        await bench.listener.close()

        assert len(pool._in_use_connections) == 0, "close() returns the PubSub connection to the pool"

        assert await bench.publish("t1", {"action": "cancel", "task_id": "t1", "published_at_ns": 81}) == 0
        await asyncio.sleep(0.05)
        assert bench.state() == {"t1": (False, "", 0), "t2": (False, "", 0)}
        assert (bench.listener._task_refs, bench.listener._task_sessions, bench.listener._last_seen) == ({}, {}, {})
        assert bench.listener._listen_task is None or bench.listener._listen_task.done()
        assert await bench.client._client.pubsub_numpat() == 0
        with pytest.raises(RuntimeError, match="register called before start"):
            bench.listener.register("t3", RedisHarness.session("t3"), bench.tasks["t1"])

    async def test_a_cancelled_listen_loop_ends_instead_of_polling_on(self, client: RedisClient) -> None:
        """Event-loop teardown cancels the loop task without ``close()``: the cancel must not be swallowed."""
        listener = SharedRedisListener(client)
        await listener.start()
        loop_task = listener._listen_task
        assert loop_task is not None
        try:
            # The cancel must land inside the polling loop, not before the task's first step.
            await client.publish("signal_ch:t0", json.dumps({"action": "ping"}))
            assert await RedisHarness.until(lambda: listener._counters["received"] == 1)
            loop_task.cancel()
            done, _ = await asyncio.wait({loop_task}, timeout=1.0)

            assert loop_task in done, "a loop that swallows its cancel keeps polling and blocks shutdown"
            with pytest.raises(RuntimeError, match="register called before start"):
                listener.register("t1", RedisHarness.session("t1"), loop_task)
        finally:
            await listener.close()

    async def test_a_closed_listener_can_be_started_again(self, bench: Bench) -> None:
        await bench.listener.close()
        await bench.listener.start()
        bench.run("t1")

        assert await bench.publish("t1", {"action": "cancel", "task_id": "t1", "published_at_ns": 91}) == 1
        assert await bench.cancelled("t1")

    async def test_release_keeps_the_subscription_until_the_last_reference(self, client: RedisClient) -> None:
        url = "redis://shared.internal:6379/0"
        first = SharedRedisListener.get_or_create(url, client)
        second = SharedRedisListener.get_or_create(url, RedisHarness.client(fakeredis.FakeServer()))
        await first.start()
        bench = Bench(client, first)
        try:
            bench.run("t1")
            assert second is first, "the first client wins for a key"

            await SharedRedisListener.release(url)

            assert SharedRedisListener.singleton_or_none() is first
            assert await bench.publish("t1", {"action": "ping"}) == 1
            assert list(first._task_refs) == ["t1"]

            await SharedRedisListener.release(url)

            assert SharedRedisListener.singleton_or_none() is None
            assert await bench.publish("t1", {"action": "cancel", "published_at_ns": 95}) == 0
            assert first._listen_task is None or first._listen_task.done()
            assert first._task_refs == {}

            await SharedRedisListener.release(url)
            await SharedRedisListener.release("redis://never-created:6379/0")
            assert SharedRedisListener._instances == {}
        finally:
            await RedisHarness.reap(*bench.tasks.values())
            await first.close()
