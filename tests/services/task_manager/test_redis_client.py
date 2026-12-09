"""RedisClient timeouts seen from the blocking stream reader.

Pool sizes, URL fallback, retry policy, ``verify`` and ``close`` are held with real objects in
``tests/core/redis/test_redis_wiring.py``; this file keeps the one invariant that spans two settings
groups and that no single-settings test can see.
"""

from __future__ import annotations

import pytest

from digitalkin.core.task_manager.redis.redis_client import RedisClient
from digitalkin.models.settings.gateway import get_gateway_settings

pytestmark = [pytest.mark.comp_core, pytest.mark.regression, pytest.mark.timeout(10)]


@pytest.mark.regression
class TestSocketTimeoutAgainstBlockingReads:
    """``socket_timeout``: "keep it above the XREAD block time and any tolerable event-loop stall"."""

    def test_the_shipped_socket_timeout_of_the_xread_pool_outlasts_the_shipped_block_window(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A socket timeout at or below the block window would abort every idle XREAD as a Redis failure.

        redis-py's implicit 5 s timer once killed in-flight reads while Redis was healthy; the value is
        read from the connections the blocking pool will open, not from the settings object.
        """
        for name in ("DIGITALKIN_REDIS_SOCKET_TIMEOUT", "DIGITALKIN_GATEWAY_STREAM_STREAM_READ_BLOCK_MS"):
            monkeypatch.delenv(name, raising=False)

        client = RedisClient("redis://cache.invalid:6379/0")
        blocking = client._blocking_client.connection_pool.make_connection()
        writing = client._client.connection_pool.make_connection()
        block_ms = get_gateway_settings().stream.stream_read_block_ms

        assert (blocking.socket_timeout, writing.socket_timeout, block_ms) == (15.0, 15.0, 50)
        assert blocking.socket_timeout > 100 * block_ms / 1000
