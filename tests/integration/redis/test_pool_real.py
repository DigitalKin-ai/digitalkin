"""``RedisClient``'s split pools against real Redis.

Contract (module docstring and ``verify``/``xread`` docstrings): blocking ``XREAD`` runs on its
own pool so parked readers cannot starve writers; ``verify`` pings *both* pools and answers
``False`` if either is unreachable; pool sizes come from ``RedisPoolSettings``.
"""

from __future__ import annotations

import asyncio
import socket
import time
from typing import TYPE_CHECKING

import pytest
import redis.asyncio as aioredis

from digitalkin.core.task_manager.redis.redis_client import RedisClient
from tests.integration.redis._sdk_stack import Knobs

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(30)]


class _Pool:
    @staticmethod
    def connections(client: aioredis.Redis) -> int:
        """Live connections a pool currently holds (idle or in use)."""
        pool = client.connection_pool
        return sum(conn.is_connected for conn in (*pool._available_connections, *pool._in_use_connections))

    @staticmethod
    def closed_port() -> int:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])


@pytest.fixture
async def one_per_pool(redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RedisClient]:
    """A client allowed exactly one connection in each pool: sharing a pool cannot go unnoticed."""  # ruff: ignore[docstring-missing-yields]
    monkeypatch.setenv("DIGITALKIN_REDIS_POOL_SIZE_DEFAULT", "1")
    monkeypatch.setenv("DIGITALKIN_REDIS_POOL_SIZE_BLOCKING", "1")
    Knobs.reload()
    client = RedisClient(redis_client.url)
    yield client
    await client.close()


@pytest.mark.concurrency
class TestSplitPoolIsolation:
    async def test_a_parked_xread_does_not_take_the_writers_connection(self, one_per_pool: RedisClient) -> None:
        """With one connection per pool, a write issued while an XREAD is parked only works on a second pool."""
        parked = asyncio.create_task(one_per_pool.xread({"pool:empty": "0-0"}, count=1, block=1500))
        await asyncio.sleep(0.2)
        assert not parked.done()

        started = time.monotonic()
        entry_id = await one_per_pool.xadd("pool:written", {"k": "v"})
        await one_per_pool.set("pool:key", "v", ex=30)
        elapsed = time.monotonic() - started

        assert elapsed < 0.5
        assert not parked.done()
        assert await one_per_pool.xlen("pool:written") == 1
        assert isinstance(entry_id, bytes)
        assert await parked == []
        assert _Pool.connections(one_per_pool._client) == 1
        assert _Pool.connections(one_per_pool._blocking_client) == 1

    async def test_a_parked_xread_returns_as_soon_as_its_stream_is_written(self, one_per_pool: RedisClient) -> None:
        started = time.monotonic()
        parked = asyncio.create_task(one_per_pool.xread({"pool:live": "0-0"}, count=5, block=5000))
        await asyncio.sleep(0.2)
        await one_per_pool.xadd("pool:other", {"n": "not for the reader"})
        first = await one_per_pool.xadd("pool:live", {"n": "1"})

        result = await asyncio.wait_for(parked, 2)

        assert time.monotonic() - started < 2
        assert result == [[b"pool:live", [(first, {b"n": b"1"})]]]


@pytest.mark.lifecycle
class TestVerifyAndClose:
    async def test_verify_opens_a_connection_in_both_pools_and_close_drops_both(
        self, redis_client: RedisClient
    ) -> None:
        client = RedisClient(redis_client.url)
        assert (_Pool.connections(client._client), _Pool.connections(client._blocking_client)) == (0, 0)

        assert await client.verify() is True
        assert (_Pool.connections(client._client), _Pool.connections(client._blocking_client)) == (1, 1)

        await client.close()
        assert (_Pool.connections(client._client), _Pool.connections(client._blocking_client)) == (0, 0)

    @pytest.mark.parametrize("dead", ["blocking", "default"])
    async def test_verify_is_false_when_either_pool_is_unreachable(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch, dead: str
    ) -> None:
        """Pinging only one pool would report a healthy gateway whose reads (or writes) all fail."""
        monkeypatch.setenv("DIGITALKIN_REDIS_HEALTH_CHECK_TIMEOUT", "1.0")
        Knobs.reload()
        client = RedisClient(redis_client.url)
        broken = aioredis.Redis.from_url(f"redis://127.0.0.1:{_Pool.closed_port()}/0")
        healthy = client._blocking_client if dead == "blocking" else client._client
        if dead == "blocking":
            client._blocking_client = broken
        else:
            client._client = broken
        try:
            assert await client.verify() is False
            assert await healthy.ping() is True
        finally:
            await healthy.aclose()
            await broken.aclose()

    async def test_verify_gives_up_after_the_health_check_timeout(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A server that accepts the connection and never answers must not hang the boot."""
        monkeypatch.setenv("DIGITALKIN_REDIS_HEALTH_CHECK_TIMEOUT", "0.3")
        Knobs.reload()
        accepted: list[asyncio.StreamWriter] = []

        async def _mute(_: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            accepted.append(writer)
            await asyncio.sleep(30)

        server = await asyncio.start_server(_mute, "127.0.0.1", 0)
        client = RedisClient(f"redis://127.0.0.1:{server.sockets[0].getsockname()[1]}/0")
        try:
            started = time.monotonic()
            assert await client.verify() is False
            assert time.monotonic() - started < 2.0
            assert len(accepted) == 2  # both pools were tried
        finally:
            for writer in accepted:
                writer.close()
            server.close()
            await client.close()


@pytest.mark.validation
class TestPoolSizing:
    @pytest.mark.parametrize(
        ("env", "default_size", "blocking_size"),
        [
            ({"DIGITALKIN_REDIS_POOL_SIZE": "9"}, 4, 4),
            ({"DIGITALKIN_REDIS_POOL_SIZE": "40", "DIGITALKIN_REDIS_POOL_SIZE_BLOCKING": "7"}, 20, 7),
            ({"DIGITALKIN_REDIS_POOL_SIZE": "40", "DIGITALKIN_REDIS_POOL_SIZE_DEFAULT": "3"}, 3, 20),
        ],
    )
    async def test_each_pool_is_capped_by_its_own_setting(
        self,
        redis_client: RedisClient,
        monkeypatch: pytest.MonkeyPatch,
        env: dict[str, str],
        default_size: int,
        blocking_size: int,
    ) -> None:
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        Knobs.reload()
        client = RedisClient(redis_client.url)
        try:
            assert client._client.connection_pool.max_connections == default_size
            assert client._blocking_client.connection_pool.max_connections == blocking_size
            # The cap is real: one more concurrent write than the pool holds is refused, not queued.
            results = await asyncio.gather(
                *[client.xadd("pool:cap", {"n": str(n)}) for n in range(default_size + 1)],
                return_exceptions=True,
            )
        finally:
            await client.close()

        refused = [r for r in results if isinstance(r, Exception)]
        assert len(refused) == 1
        assert type(refused[0]).__name__ == "MaxConnectionsError"


@pytest.mark.contract
class TestKeyCommands:
    async def test_delete_removes_every_named_key_and_counts_only_the_ones_that_existed(
        self, redis_client: RedisClient
    ) -> None:
        await redis_client.set("del:a", "1", ex=60)
        await redis_client.set("del:b", "1", ex=60)

        removed = await redis_client.delete("del:a", "del:missing", "del:b")

        assert removed == 2
        assert await redis_client.exists("del:a", "del:b") == 0
