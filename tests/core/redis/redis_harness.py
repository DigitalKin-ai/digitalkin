"""Shared harness of the ``tests/core/redis`` slice.

Builds the production ``RedisClient`` over fakeredis: only the socket is faked, every wrapper
method, pool choice and Lua script under test is the real one. The two pools are separate
fakeredis connections so a test can tell which pool carried a command.
"""

from __future__ import annotations

import asyncio
from typing import Any

import fakeredis
import fakeredis.aioredis as fakeredis_aio

from digitalkin.core.task_manager.redis.redis_client import RedisClient
from digitalkin.core.task_manager.task_session import TaskSession
from tests.mocks import SimpleMockModule


class RedisHarness:
    """Factories for the real objects the slice drives."""

    @staticmethod
    def client(
        server: fakeredis.FakeServer | None = None, blocking_server: fakeredis.FakeServer | None = None
    ) -> RedisClient:
        """Real ``RedisClient`` whose two pools talk to fakeredis.

        Args:
            server: Backing server of the default pool; a fresh one when omitted.
            blocking_server: Backing server of the blocking pool; the default pool's when omitted.

        Returns:
            The client; the caller closes it.
        """
        server = server or fakeredis.FakeServer()
        client = RedisClient("redis://harness:not-a-real-secret@redis.invalid:6379/0")
        client._client = fakeredis_aio.FakeRedis(server=server)
        client._blocking_client = fakeredis_aio.FakeRedis(server=blocking_server or server)
        return client

    @staticmethod
    def session(task_id: str, mission_id: str = "missions:harness") -> TaskSession:
        """Real ``TaskSession`` over a real ``BaseModule`` subclass.

        Returns:
            The session, in its initial state.
        """
        return TaskSession(
            task_id, mission_id, SimpleMockModule(task_id, mission_id, "setups:harness", "setup_versions:1")
        )

    @staticmethod
    async def until(predicate: Any, timeout: float = 2.0) -> bool:
        """Poll ``predicate`` until it is true or ``timeout`` elapses.

        Returns:
            The last value of ``predicate()``.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while not predicate() and loop.time() < deadline:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0.005)
        return bool(predicate())

    @staticmethod
    async def reap(*tasks: asyncio.Task[Any]) -> None:
        """Cancel and await every task, swallowing their outcome."""
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
