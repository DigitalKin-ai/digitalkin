"""In-process TCP fault proxy in front of the real test Redis.

Toxiproxy needs its own container; this gives the same faults (outage, connection reset,
latency, black hole) from inside the test process, so the chaos suite runs wherever the
integration suite runs. The SDK's ``RedisClient`` dials the proxy; an untouched admin client
dials Redis directly to observe.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
from typing import TYPE_CHECKING
from urllib.parse import urlparse

import pytest

from digitalkin.core.task_manager.redis.redis_client import RedisClient
from tests.integration.redis._sdk_stack import Knobs

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator


class FaultProxy:
    """Forwards bytes both ways; faults are switched on and off by the test."""

    def __init__(self, upstream_host: str, upstream_port: int) -> None:
        self._upstream = (upstream_host, upstream_port)
        self._server: asyncio.AbstractServer | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._pumps: set[asyncio.Task[None]] = set()
        self.port = 0
        self.latency_s = 0.0
        self.black_hole = False
        self.accepted = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", self.port)
        self.port = self._server.sockets[0].getsockname()[1]

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.accepted += 1
        try:
            up_reader, up_writer = await asyncio.open_connection(*self._upstream)
        except OSError:
            writer.close()
            return
        self._writers.update({writer, up_writer})
        for source, sink, delayed in ((reader, up_writer, False), (up_reader, writer, True)):
            pump = asyncio.create_task(self._pump(source, sink, delayed=delayed))
            self._pumps.add(pump)
            pump.add_done_callback(self._pumps.discard)

    async def _pump(self, source: asyncio.StreamReader, sink: asyncio.StreamWriter, *, delayed: bool) -> None:
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            while data := await source.read(65536):
                if self.black_hole:
                    continue
                if delayed and self.latency_s:
                    await asyncio.sleep(self.latency_s)
                sink.write(data)
                await sink.drain()
        except (OSError, asyncio.CancelledError):
            pass
        finally:
            sink.close()

    async def reset_connections(self) -> int:
        """Drop every open connection (a network blip); new ones are accepted at once.

        Returns:
            How many client connections were dropped.
        """
        dropped = len(self._writers) // 2
        for writer in list(self._writers):
            writer.close()
        self._writers.clear()
        for pump in list(self._pumps):
            pump.cancel()
        await asyncio.sleep(0.05)
        return dropped

    async def down(self) -> None:
        """Outage: refuse new connections and drop the open ones."""
        server, self._server = self._server, None
        if server is not None:
            server.close()
        await self.reset_connections()
        if server is not None:
            await server.wait_closed()

    async def up(self) -> None:
        if self._server is None:
            await self.start()

    async def close(self) -> None:
        await self.down()


class Chaos:
    """Fixtures' plumbing: where the real Redis is, and a client that goes through the proxy."""

    @staticmethod
    async def cycle_pools(client: RedisClient) -> None:
        """Traffic after a blip: every pooled connection is used once, so the stale ones are replaced."""
        await asyncio.gather(*[client.exists("chaos:cycle") for _ in range(20)], return_exceptions=True)
        await asyncio.gather(
            *[client.xread({"chaos:cycle": "0-0"}, count=1, block=1) for _ in range(20)], return_exceptions=True
        )

    @staticmethod
    def redis_url() -> str:
        return os.environ.get("DIGITALKIN_REDIS_URL", "redis://localhost:6399/0")

    @classmethod
    @contextlib.asynccontextmanager
    async def rig(
        cls, monkeypatch: pytest.MonkeyPatch
    ) -> AsyncGenerator[tuple[FaultProxy, RedisClient, RedisClient], None]:
        """``(proxy, client through the proxy, admin client straight to Redis)``; skips without Redis."""  # ruff: ignore[docstring-missing-yields]
        monkeypatch.setenv("DIGITALKIN_REDIS_POOL_SIZE", "40")
        monkeypatch.setenv("DIGITALKIN_REDIS_HEALTH_CHECK_TIMEOUT", "2.0")
        monkeypatch.setenv("DIGITALKIN_REDIS_SOCKET_TIMEOUT", "1.0")
        Knobs.reload()
        admin = RedisClient(cls.redis_url())
        if not await admin.verify():
            await admin.close()
            message = f"Redis not reachable at {cls.redis_url()} (docker compose up -d tests-redis)"
            if os.environ.get("DIGITALKIN_REQUIRE_REDIS"):
                pytest.fail(message)
            pytest.skip(message)
        await admin._client.flushdb()
        parsed = urlparse(cls.redis_url())
        proxy = FaultProxy(parsed.hostname or "localhost", parsed.port or 6379)
        await proxy.start()
        through = RedisClient(f"redis://127.0.0.1:{proxy.port}{parsed.path or '/0'}")
        try:
            yield proxy, through, admin
        finally:
            proxy.black_hole = False
            proxy.latency_s = 0.0
            await through.close()
            await proxy.close()
            await admin._client.flushdb()
            await admin.close()
