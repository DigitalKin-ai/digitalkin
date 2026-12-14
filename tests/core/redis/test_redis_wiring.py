"""``RedisClient`` construction, health check and shutdown.

Contract (``redis_client.py`` docstrings, ``RedisPoolSettings`` field descriptions): two pools sized
from the settings; only the blocking (XREAD) pool retries, the XADD pool stays at zero retries so a
frame is never duplicated; ``verify()`` is true only when BOTH pools answer within
``health_check_timeout`` and never raises; the URL is masked in every log line; ``close()`` closes both pools.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Any

import pytest

pytest.importorskip("fakeredis")

import fakeredis.aioredis as fakeredis_aio
from redis.backoff import ExponentialBackoff, NoBackoff
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from digitalkin.core.task_manager.redis.redis_client import RedisClient
from tests.core.redis.redis_harness import RedisHarness

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(15)]


class PoolProbe:
    """Reads what the real redis-py pools were configured with, without opening a socket."""

    @staticmethod
    def describe(pool_client: Any) -> dict[str, Any]:
        """Effective settings of one pool, taken from a connection it would hand out.

        Returns:
            Size, target, timeouts and retry policy of the pool.
        """
        pool = pool_client.connection_pool
        conn = pool.make_connection()
        return {
            "max_connections": pool.max_connections,
            "host": conn.host,
            "port": conn.port,
            "db": conn.db,
            "socket_timeout": conn.socket_timeout,
            "health_check_interval": conn.health_check_interval,
            "retries": conn.retry.get_retries(),
            "backoff": type(conn.retry._backoff),
            "decode_responses": pool_client.get_encoder().decode_responses,
        }


class _UnresponsivePool:
    """A pool whose PING never answers (half-open socket)."""

    def __init__(self) -> None:
        self.closed = False

    async def ping(self) -> bool:
        await asyncio.Event().wait()
        return True

    async def aclose(self) -> None:
        self.closed = True


class _ClosablePool:
    """Records ``aclose()``; optionally fails it like ``ConnectionPool.disconnect`` does on a dead socket."""

    def __init__(self, error: Exception | None = None) -> None:
        self.closed = 0
        self._error = error

    async def aclose(self) -> None:
        self.closed += 1
        if self._error is not None:
            raise self._error


@pytest.mark.unit
class TestPoolConstruction:
    """Both pools are built from ``RedisPoolSettings``; the two differ only where the contract says so."""

    def test_defaults_split_the_pool_in_half_and_only_the_blocking_pool_retries(self) -> None:
        client = RedisClient("redis://cache.internal:6390/4")

        default, blocking = PoolProbe.describe(client._client), PoolProbe.describe(client._blocking_client)

        shared = {
            "max_connections": 1000,
            "host": "cache.internal",
            "port": 6390,
            "db": 4,
            "socket_timeout": 15.0,
            "health_check_interval": 15,
            "decode_responses": False,
        }
        assert default == {**shared, "retries": 0, "backoff": NoBackoff}
        assert blocking == {**shared, "retries": 3, "backoff": ExponentialBackoff}
        blocking_conn = client._blocking_client.connection_pool.make_connection()
        assert set(blocking_conn.retry_on_error) == {RedisConnectionError, RedisTimeoutError}
        backoff = blocking_conn.retry._backoff
        assert [backoff.compute(failures) for failures in (0, 1, 5, 10)] == [0.01, 0.02, 0.32, 0.5]

    def test_each_pool_takes_its_own_size_and_settings_from_the_environment(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_REDIS_POOL_SIZE", "40")
        monkeypatch.setenv("DIGITALKIN_REDIS_POOL_SIZE_DEFAULT", "5")
        monkeypatch.setenv("DIGITALKIN_REDIS_POOL_SIZE_BLOCKING", "9")
        monkeypatch.setenv("DIGITALKIN_REDIS_HEALTH_CHECK_INTERVAL", "30")
        monkeypatch.setenv("DIGITALKIN_REDIS_SOCKET_TIMEOUT", "2.5")
        monkeypatch.setenv("DIGITALKIN_REDIS_BLOCKING_READ_RETRIES", "7")

        client = RedisClient("redis://cache.internal:6390/4")
        default, blocking = PoolProbe.describe(client._client), PoolProbe.describe(client._blocking_client)

        assert (default["max_connections"], blocking["max_connections"]) == (5, 9)
        assert (default["retries"], blocking["retries"]) == (0, 7), "a retried XADD would duplicate a stream frame"
        assert (default["socket_timeout"], blocking["socket_timeout"]) == (2.5, 2.5)
        assert default["health_check_interval"] == blocking["health_check_interval"] == 30

    def test_odd_total_is_halved_for_each_pool_unless_one_is_set(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_REDIS_POOL_SIZE", "7")
        monkeypatch.setenv("DIGITALKIN_REDIS_POOL_SIZE_BLOCKING", "2")

        client = RedisClient("redis://cache.internal:6390/4")

        assert client._client.connection_pool.max_connections == 3
        assert client._blocking_client.connection_pool.max_connections == 2

    def test_zero_blocking_retries_is_honoured(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_REDIS_BLOCKING_READ_RETRIES", "0")

        client = RedisClient("redis://cache.internal:6390/4")

        assert PoolProbe.describe(client._blocking_client)["retries"] == 0

    def test_empty_url_falls_back_to_the_settings_url_for_both_pools(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_REDIS_URL", "redis://from-env.internal:6400/9")

        fallback = RedisClient("")
        explicit = RedisClient("redis://explicit.internal:6401/2")

        assert fallback.url == "redis://from-env.internal:6400/9"
        assert [
            (p["host"], p["port"], p["db"])
            for p in map(PoolProbe.describe, (fallback._client, fallback._blocking_client))
        ] == [("from-env.internal", 6400, 9)] * 2
        assert explicit.url == "redis://explicit.internal:6401/2"
        assert PoolProbe.describe(explicit._blocking_client)["host"] == "explicit.internal"

    def test_the_two_pools_never_share_connections(self) -> None:
        client = RedisClient("redis://cache.internal:6390/4")

        assert client._client is not client._blocking_client
        assert client._client.connection_pool is not client._blocking_client.connection_pool


@pytest.mark.security
class TestUrlNeverLoggedInClear:
    """``RedisClient.url`` is "masked in logs": creation and failed health check both log it."""

    @pytest.mark.parametrize(
        "url",
        [
            pytest.param("redis://svc:hunter2pw@cache.internal:6390/0", id="user-and-password"),
            pytest.param("redis://:hunter2pw@cache.internal:6390/0", id="password-only"),
            pytest.param("rediss://svc:hunter2pw@[::1]:6390/0", id="tls-ipv6"),
            pytest.param("redis://svc:hunter2@pw@cache.internal:6390/0", id="raw-at-sign-in-password"),
            pytest.param("redis://cache.internal:6390/0?password=hunter2pw", id="password-in-query"),
        ],
    )
    async def test_password_is_absent_from_creation_and_health_check_logs(
        self, url: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            client = RedisClient(url)
            client._client = fakeredis_aio.FakeRedis(connected=False)
            client._blocking_client = fakeredis_aio.FakeRedis(connected=False)
            assert await client.verify() is False
            await client.close()

        lines = [r.getMessage() for r in caplog.records]
        assert [line.split(" ")[0:3] for line in lines if "cache.internal" in line or "[::1]" in line] == [
            ["RedisClient", "created", "for"],
            ["Redis", "health", "check"],
        ]
        assert [line for line in lines if "hunter2" in line or "pw@" in line] == []

    def test_the_real_password_still_reaches_the_pools(self) -> None:
        client = RedisClient("redis://svc:hunter2pw@cache.internal:6390/0")

        assert client._client.connection_pool.connection_kwargs["password"] == "hunter2pw"
        assert client._blocking_client.connection_pool.connection_kwargs["password"] == "hunter2pw"


@pytest.mark.chaos
class TestVerify:
    """``verify()`` answers for both pools, within the configured timeout, without raising."""

    @pytest.mark.parametrize(
        ("default_up", "blocking_up", "expected"),
        [
            pytest.param(True, True, True, id="both-up"),
            pytest.param(False, True, False, id="default-pool-down"),
            pytest.param(True, False, False, id="blocking-pool-down"),
            pytest.param(False, False, False, id="both-down"),
        ],
    )
    async def test_true_only_when_both_pools_answer(self, default_up: bool, blocking_up: bool, expected: bool) -> None:
        client = RedisClient("redis://cache.internal:6390/0")
        client._client = fakeredis_aio.FakeRedis(connected=default_up)
        client._blocking_client = fakeredis_aio.FakeRedis(connected=blocking_up)
        try:
            assert await client.verify() is expected
        finally:
            await client.close()

    @pytest.mark.parametrize("hanging", ["_client", "_blocking_client"])
    async def test_a_pool_that_never_answers_fails_within_the_health_check_timeout(
        self, hanging: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_REDIS_HEALTH_CHECK_TIMEOUT", "0.05")
        client = RedisHarness.client()
        healthy = client._client if hanging == "_blocking_client" else client._blocking_client
        monkeypatch.setattr(client, hanging, _UnresponsivePool())
        loop = asyncio.get_running_loop()
        started = loop.time()

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            result = await asyncio.wait_for(client.verify(), 2)
        elapsed = loop.time() - started

        assert result is False
        assert 0.04 <= elapsed < 1.0
        assert [r.getMessage() for r in caplog.records if "health check" in r.getMessage()] == [
            "Redis health check failed for redis://harness:****@redis.invalid:6379/0"
        ]
        await healthy.aclose()

    async def test_a_falsy_ping_reply_is_not_healthy(self, monkeypatch: pytest.MonkeyPatch) -> None:
        client = RedisHarness.client()

        async def falsy_ping() -> bool:  # ruff: ignore[unused-async]
            return False

        monkeypatch.setattr(client._blocking_client, "ping", falsy_ping)
        try:
            assert await client.verify() is False
        finally:
            await client.close()


@pytest.mark.lifecycle
class TestClose:
    """``close()`` releases both pools."""

    async def test_close_closes_each_pool_exactly_once(self) -> None:
        client = RedisClient("redis://cache.internal:6390/0")
        default, blocking = _ClosablePool(), _ClosablePool()
        client._client, client._blocking_client = default, blocking  # type: ignore[assignment]

        await client.close()

        assert (default.closed, blocking.closed) == (1, 1)

    async def test_blocking_pool_is_still_closed_when_the_default_pool_fails_to_close(self) -> None:
        client = RedisClient("redis://cache.internal:6390/0")
        default, blocking = _ClosablePool(RedisConnectionError("socket already gone")), _ClosablePool()
        client._client, client._blocking_client = default, blocking  # type: ignore[assignment]

        with contextlib.suppress(RedisConnectionError):
            await client.close()

        assert (default.closed, blocking.closed) == (1, 1)
