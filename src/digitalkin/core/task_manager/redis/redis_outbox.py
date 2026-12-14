"""Durable copy, in Redis, of the writes no answer confirmed."""

from __future__ import annotations

import json
import time
from typing import TYPE_CHECKING

from redis.exceptions import RedisError

from digitalkin.logger import logger
from digitalkin.models.settings.redis import get_redis_settings

if TYPE_CHECKING:
    from digitalkin.core.task_manager.redis.redis_client import RedisClient


class RedisOutbox:
    """Durable copy, in Redis, of the writes no answer confirmed.

    A strategy that parks a write in memory keeps a copy here, so the write outlives the process. One hash
    per service, ``outbox:{service}``: field = the write's idempotency key, value = the entry the strategy
    serialized. A write the backend confirms is released; one it refuses for good moves to
    ``outbox:dead:{service}`` with the refusal, for reconciliation. A process that starts resends what a
    stopped one left, under the same keys: a write sent twice is applied once by a backend that reads the
    key. Both hashes keep ``DIGITALKIN_REDIS_OUTBOX_TTL`` (7 days) from their last write.

    Redis failing never fails the write it backs: the in-memory copy still holds it, and the error is logged.
    """

    def __init__(self, redis_client: RedisClient) -> None:
        """Bind the outbox to the process's Redis client.

        Args:
            redis_client: Shared Redis connection pool.
        """
        self._redis = redis_client
        self._ttl = get_redis_settings().outbox_ttl

    async def keep(self, service: str, key: str, entry: str) -> bool:
        """Store a write no answer confirmed; storing it again changes nothing.

        Args:
            service: The service the write goes to, e.g. ``cost``.
            key: The write's idempotency key.
            entry: The write, serialized by its strategy.

        Returns:
            Whether Redis holds the write.
        """
        pipe = self._redis.pipeline()
        pipe.hset(f"outbox:{service}", key, entry)
        pipe.expire(f"outbox:{service}", self._ttl)
        try:
            await pipe.execute()
        except RedisError as error:
            # TODO(validate): OUTBOX-UNAVAILABLE a Redis outage leaves the write in memory only, the task goes on
            logger.warning("[VALIDATE OUTBOX-UNAVAILABLE] %s write key=%s kept in memory only: %s", service, key, error)
            return False
        # TODO(validate): OUTBOX-KEPT a parked write is in outbox:{service} until confirmed or refused
        logger.info("[VALIDATE OUTBOX-KEPT] %s write key=%s kept in outbox:%s", service, key, service)
        return True

    async def release(self, service: str, key: str) -> None:
        """Drop a write the backend confirmed.

        Args:
            service: The service the write went to.
            key: The write's idempotency key.
        """
        try:
            await self._redis.hdel(f"outbox:{service}", key)
        except RedisError as error:
            # A copy left behind is resent at the next start, and answered with the recorded write.
            logger.warning("Outbox could not release %s write key=%s: %s", service, key, error)

    async def bury(self, service: str, key: str, entry: str, reason: str) -> None:
        """Move a write the backend refused for good to the dead letters, with the refusal.

        Args:
            service: The service the write went to.
            key: The write's idempotency key.
            entry: The write, serialized by its strategy.
            reason: The refusal.
        """
        pipe = self._redis.pipeline()
        pipe.hdel(f"outbox:{service}", key)
        pipe.hset(f"outbox:dead:{service}", key, json.dumps({"entry": entry, "reason": reason, "at": time.time()}))
        pipe.expire(f"outbox:dead:{service}", self._ttl)
        try:
            await pipe.execute()
        except RedisError as error:
            logger.warning("Outbox could not bury %s write key=%s (%s): %s", service, key, reason, error)
            return
        # TODO(validate): OUTBOX-DEAD a refused write is kept in outbox:dead:{service} with its refusal
        logger.error("[VALIDATE OUTBOX-DEAD] %s write key=%s refused, kept in outbox:dead:%s", service, key, service)

    async def entries(self, service: str) -> dict[str, str]:
        """Read every write still waiting for a confirmation.

        Args:
            service: The service the writes go to.

        Returns:
            Idempotency key to serialized write; empty when Redis cannot be read.
        """
        try:
            stored = await self._redis.hgetall(f"outbox:{service}")
        except RedisError as error:
            logger.warning("Outbox could not read outbox:%s: %s", service, error)
            return {}
        return {key.decode(): entry.decode() for key, entry in stored.items()}
