"""RedisTaskManager: the sender side of the signal transport, over a real pub/sub (fakeredis).

Only the socket is faked: the manager publishes through the production ``RedisClient`` and the
receiving side is the production ``SharedRedisListener`` with real ``TaskSession`` objects, so a
payload or a channel name the listener would not understand fails here.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, Any

import pytest

pytest.importorskip("fakeredis")

import fakeredis
import fakeredis.aioredis as fakeredis_aio
from redis.exceptions import ConnectionError as RedisConnectionError
from tests.mocks import SimpleMockModule

from digitalkin.core.task_manager.redis.redis_client import RedisClient
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.core.task_manager.task_session import TaskSession
from digitalkin.models.core.task_monitor import SignalMessage, SignalType
from digitalkin.services.task_manager.redis_task_manager import RedisTaskManager

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_services, pytest.mark.timeout(20)]


class Bench:
    """A fake Redis server, the production client on top of it, and what a test needs to observe both."""

    KEY = "redis://bench.invalid:6379/0"

    def __init__(self) -> None:
        self.server = fakeredis.FakeServer()
        self.client = RedisClient(Bench.KEY)
        self.client._client = fakeredis_aio.FakeRedis(server=self.server)
        self.client._blocking_client = fakeredis_aio.FakeRedis(server=self.server)
        self.observer = fakeredis_aio.FakeRedis(server=self.server)
        self.sessions: dict[str, TaskSession] = {}
        self.tasks: dict[str, asyncio.Task[None]] = {}

    async def subscribe(self, *channels: str) -> Any:
        """A raw subscriber on exact channel names, with its confirmations already drained."""
        pubsub = self.observer.pubsub()
        await pubsub.subscribe(*channels)
        for _ in channels:
            await pubsub.get_message(timeout=1.0)
        return pubsub

    @staticmethod
    async def received(pubsub: Any) -> list[tuple[str, Any]]:
        """Every pending message as ``(channel, decoded JSON)``."""
        messages = []
        while (message := await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)) is not None:
            messages.append((message["channel"].decode(), json.loads(message["data"])))
        return messages

    def run_task(self, listener: SharedRedisListener, task_id: str) -> None:
        """Register a long-running task and its real session on the listener."""
        self.sessions[task_id] = TaskSession(
            task_id, "missions:alpha", SimpleMockModule(task_id, "missions:alpha", "setups:alpha", "setup_versions:1")
        )
        self.tasks[task_id] = asyncio.create_task(asyncio.sleep(60), name=task_id)
        listener.register(task_id, self.sessions[task_id], self.tasks[task_id])

    @staticmethod
    def signal(task_id: str, action: SignalType) -> dict[str, Any]:
        """The record ``BaseTaskManager.send_signal`` builds for a task."""
        return SignalMessage(
            task_id=task_id,
            mission_id="missions:alpha",
            setup_id="setups:alpha",
            setup_version_id="setup_versions:alpha-1",
            action=action,
        ).model_dump(exclude_none=True)

    async def settled(self, task_id: str) -> bool:
        """Wait for a task to finish; False when it is still running after two seconds."""
        done, _ = await asyncio.wait({self.tasks[task_id]}, timeout=2.0)
        return bool(done)

    async def close(self) -> None:
        for task in self.tasks.values():
            task.cancel()
        await asyncio.gather(*self.tasks.values(), return_exceptions=True)
        self.server.connected = True
        await self.observer.aclose()
        await self.client.close()


@pytest.fixture
async def bench() -> AsyncIterator[Bench]:
    SharedRedisListener._instances.clear()
    running = Bench()
    yield running
    for listener in list(SharedRedisListener._instances.values()):
        await listener.close()
    SharedRedisListener._instances.clear()
    await running.close()


@pytest.mark.unit
class TestPublishedSignal:
    """``send_signal`` publishes the JSON of the record on ``signal_ch:{task_id}`` and hands the record back."""

    async def test_the_real_signal_record_is_published_as_json_on_the_channel_of_its_task_only(
        self, bench: Bench
    ) -> None:
        """The record holds an enum and a datetime; the payload holds values JSON has no type for."""
        manager = RedisTaskManager(bench.client, Bench.KEY)
        pubsub = await bench.subscribe("signal_ch:tasks:7", "signal_ch:tasks:70", "signal_ch:tasks:", "signal_ch:7")
        record = SignalMessage(
            task_id="tasks:7",
            mission_id="missions:alpha",
            setup_id="setups:alpha",
            setup_version_id="setup_versions:alpha-1",
            action=SignalType.CANCEL,
            timestamp=datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=timezone.utc),
            payload={"reason": "ünï ✓", "attempt": 2, "trace": uuid.UUID(int=7), "budget": Decimal("1.50")},
        ).model_dump(exclude_none=True)

        returned = await manager.send_signal("tasks:7", record)

        assert await Bench.received(pubsub) == [
            (
                "signal_ch:tasks:7",
                {
                    "task_id": "tasks:7",
                    "mission_id": "missions:alpha",
                    "setup_id": "setups:alpha",
                    "setup_version_id": "setup_versions:alpha-1",
                    "action": "cancel",
                    "timestamp": "2026-01-02 03:04:05.000006+00:00",
                    "payload": {
                        "reason": "ünï ✓",
                        "attempt": 2,
                        "trace": "00000000-0000-0000-0000-000000000007",
                        "budget": "1.50",
                    },
                },
            )
        ]
        assert returned is record
        assert record["timestamp"] == datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=timezone.utc)
        assert record["action"] is SignalType.CANCEL

    async def test_every_signal_is_published_even_when_it_repeats_the_previous_one(self, bench: Bench) -> None:
        """Deduplication belongs to the listener; a sender that swallowed a repeat would lose a retry."""
        manager = RedisTaskManager(bench.client, Bench.KEY)
        pubsub = await bench.subscribe("signal_ch:tasks:7", "signal_ch:tasks:8")

        await manager.send_signal("tasks:7", {"action": "cancel", "n": 1})
        await manager.send_signal("tasks:8", {"action": "stop", "payload": None})
        await manager.send_signal("tasks:7", {"action": "cancel", "n": 1})

        assert await Bench.received(pubsub) == [
            ("signal_ch:tasks:7", {"action": "cancel", "n": 1}),
            ("signal_ch:tasks:8", {"action": "stop", "payload": None}),
            ("signal_ch:tasks:7", {"action": "cancel", "n": 1}),
        ]


@pytest.mark.smoke
class TestSignalDelivery:
    """What the manager sends is what the production listener turns into a cancelled task."""

    @pytest.mark.parametrize("action", [SignalType.CANCEL, SignalType.STOP])
    async def test_a_cancel_or_stop_reaches_the_addressed_task_and_leaves_its_neighbours_running(
        self, bench: Bench, action: SignalType
    ) -> None:
        manager = RedisTaskManager(bench.client, Bench.KEY)
        await manager._listener.start()
        for task_id in ("tasks:7", "tasks:70", "tasks:"):
            bench.run_task(manager._listener, task_id)

        await manager.send_signal("tasks:7", Bench.signal("tasks:7", action))

        assert await bench.settled("tasks:7")
        assert bench.tasks["tasks:7"].cancelled()
        assert {task_id: session.pending_signal_action for task_id, session in bench.sessions.items()} == {
            "tasks:7": action.value,
            "tasks:70": "",
            "tasks:": "",
        }
        assert [bench.tasks[task_id].done() for task_id in ("tasks:70", "tasks:")] == [False, False]

    async def test_a_start_signal_is_delivered_without_cancelling_the_task(self, bench: Bench) -> None:
        """The cancel sent afterwards to a second task proves the listener had already handled the start."""
        manager = RedisTaskManager(bench.client, Bench.KEY)
        await manager._listener.start()
        for task_id in ("tasks:7", "tasks:8"):
            bench.run_task(manager._listener, task_id)

        await manager.send_signal("tasks:7", Bench.signal("tasks:7", SignalType.START))
        await manager.send_signal("tasks:8", Bench.signal("tasks:8", SignalType.CANCEL))

        assert await bench.settled("tasks:8")
        assert not bench.tasks["tasks:7"].done()
        assert (bench.sessions["tasks:7"].pending_signal_action, manager._listener._counters["received"]) == ("", 2)


@pytest.mark.lifecycle
class TestListenerSharing:
    """The manager only holds a ref on the listener of its key.

    Contract: the listener is "kept alive while the process has at least one active task manager".
    """

    async def test_managers_on_one_key_share_one_listener_that_outlives_the_first_close(self, bench: Bench) -> None:
        first = RedisTaskManager(bench.client, Bench.KEY)
        second = RedisTaskManager(bench.client, Bench.KEY)
        listener = first._listener
        await listener.start()
        listening = listener._listen_task
        bench.run_task(listener, "tasks:7")
        assert second._listener is listener

        await first.close()

        assert SharedRedisListener._instances == {Bench.KEY: listener}
        await second.send_signal("tasks:7", Bench.signal("tasks:7", SignalType.CANCEL))
        assert await bench.settled("tasks:7")

        await second.close()

        assert SharedRedisListener._instances == {}
        assert listening is not None
        assert listening.done()
        assert listener._pubsub is None

    async def test_a_manager_created_after_the_last_close_gets_a_fresh_listener(self, bench: Bench) -> None:
        first = RedisTaskManager(bench.client, Bench.KEY)
        retired = first._listener
        await first.close()
        await first.close()

        again = RedisTaskManager(bench.client, Bench.KEY)

        assert again._listener is not retired
        assert SharedRedisListener._instances == {Bench.KEY: again._listener}
        assert again._listener._refcount == 1

    async def test_managers_on_different_keys_do_not_share_and_close_independently(self, bench: Bench) -> None:
        east = RedisTaskManager(bench.client, "redis://east.invalid:6379/0")
        west = RedisTaskManager(bench.client, "redis://west.invalid:6379/0")
        assert east._listener is not west._listener

        await east.close()

        assert SharedRedisListener._instances == {"redis://west.invalid:6379/0": west._listener}

    async def test_closing_one_manager_twice_leaves_the_listener_of_the_other_alive(self, bench: Bench) -> None:
        first = RedisTaskManager(bench.client, Bench.KEY)
        second = RedisTaskManager(bench.client, Bench.KEY)
        await second._listener.start()
        bench.run_task(second._listener, "tasks:7")

        await first.close()
        await first.close()

        assert SharedRedisListener._instances == {Bench.KEY: second._listener}
        await second.send_signal("tasks:7", Bench.signal("tasks:7", SignalType.CANCEL))
        assert await bench.settled("tasks:7")


@pytest.mark.chaos
class TestRedisOutage:
    """A signal that could not be published is an error for the caller, never a silent success."""

    async def test_a_publish_during_an_outage_raises_and_is_not_delivered_once_redis_is_back(
        self, bench: Bench
    ) -> None:
        manager = RedisTaskManager(bench.client, Bench.KEY)
        pubsub = await bench.subscribe("signal_ch:tasks:7")
        bench.server.connected = False

        with pytest.raises(RedisConnectionError):
            await manager.send_signal("tasks:7", {"action": "cancel", "attempt": 1})

        bench.server.connected = True
        await manager.send_signal("tasks:7", {"action": "cancel", "attempt": 2})

        assert await Bench.received(pubsub) == [("signal_ch:tasks:7", {"action": "cancel", "attempt": 2})]

    async def test_close_during_an_outage_still_releases_the_listener(self, bench: Bench) -> None:
        manager = RedisTaskManager(bench.client, Bench.KEY)
        listener = manager._listener
        await listener.start()
        listening = listener._listen_task
        bench.server.connected = False

        await manager.close()

        assert SharedRedisListener._instances == {}
        assert listening is not None
        assert listening.done()
        assert listener._pubsub is None
