"""TTLs the Redis layer of this slice is responsible for ("Every key carries a TTL").

- ``idem:{task_id}``: ``RedisSettings.idem_ttl`` at the first claim; a ``RECLAIMED`` or ``TAKEN``
  claim leaves it untouched (``redis_idempotency.py``).
- No ``task:{task_id}:cursor``: the stream reader writes no key (``proto_streams.py``).

Stream and tombstone TTLs are written by the module runner and the gateway; they are covered there.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

pytest.importorskip("fakeredis")


from digitalkin.core.task_manager.redis.redis_idempotency import RedisIdempotency
from digitalkin.models.core.redis import ClaimResult
from digitalkin.models.settings.redis import get_redis_settings
from tests.core.redis.redis_harness import RedisHarness

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(15)]


@pytest.fixture
async def client() -> AsyncGenerator[RedisClient, None]:
    c = RedisHarness.client()
    yield c
    await c.close()


@pytest.mark.idempotency
class TestClaimTtl:
    """The claim expires after ``idem_ttl`` counted from the FIRST claim."""

    @pytest.mark.parametrize(
        ("env_value", "ttl"),
        [
            pytest.param(None, 3600, id="default-1h"),
            pytest.param("45", 45, id="short"),
            pytest.param("86400", 86400, id="one-day"),
        ],
    )
    async def test_first_claim_sets_the_configured_ttl(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch, env_value: str | None, ttl: int
    ) -> None:
        if env_value is not None:
            monkeypatch.setenv("DIGITALKIN_REDIS_IDEM_TTL", env_value)
            get_redis_settings.cache_clear()

        assert await RedisIdempotency(client).claim("t1", "inst_a", "missions:m") is ClaimResult.CLAIMED

        assert ttl - 2 < await client._client.ttl("idem:t1") <= ttl
        assert (ttl - 2) * 1000 < await client._client.pttl("idem:t1") <= ttl * 1000, "seconds, not milliseconds"

    @pytest.mark.parametrize(
        ("retry_as", "outcome"),
        [
            pytest.param(("inst_a", "missions:m"), ClaimResult.RECLAIMED, id="reclaimed"),
            pytest.param(("inst_b", "missions:m"), ClaimResult.TAKEN, id="taken"),
        ],
    )
    async def test_a_refused_claim_neither_extends_nor_shortens_the_ttl(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch, retry_as: tuple[str, str], outcome: ClaimResult
    ) -> None:
        guard = RedisIdempotency(client)
        await guard.claim("t1", "inst_a", "missions:m")
        # The claim is old (7 s left) and the configured TTL has since been changed both ways.
        await client.expire("idem:t1", 7)

        for configured in ("3600", "2"):
            monkeypatch.setenv("DIGITALKIN_REDIS_IDEM_TTL", configured)
            get_redis_settings.cache_clear()
            assert await guard.claim("t1", *retry_as) is outcome
            assert 5 < await client._client.ttl("idem:t1") <= 7

    async def test_a_claim_after_release_gets_a_full_ttl_again(self, client: RedisClient) -> None:
        guard = RedisIdempotency(client)
        await guard.claim("t1", "inst_a", "missions:m")
        await client.expire("idem:t1", 7)

        await guard.release("t1")

        assert await client._client.ttl("idem:t1") == -2
        assert await guard.claim("t1", "inst_b", "missions:m") is ClaimResult.CLAIMED
        assert 3598 < await client._client.ttl("idem:t1") <= 3600

    async def test_no_claim_is_ever_stored_without_a_ttl(self, client: RedisClient) -> None:
        guard = RedisIdempotency(client)
        for i in range(6):
            await guard.claim(f"t{i % 3}", f"inst_{i % 2}", "missions:m")

        ttls = {key: await client._client.ttl(key) for key in await client._client.keys("idem:*")}

        assert sorted(ttls) == [b"idem:t0", b"idem:t1", b"idem:t2"]
        assert all(3598 < ttl <= 3600 for ttl in ttls.values()), ttls
