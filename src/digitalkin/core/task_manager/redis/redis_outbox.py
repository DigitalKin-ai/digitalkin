"""Durable copy, in Redis, of the writes no answer confirmed."""

from __future__ import annotations

import json
import time
from typing import TYPE_CHECKING

from redis.exceptions import RedisError

from digitalkin.debug_value import DebugValue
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
            # Not at the top: digitalkin.modules imports the services.
            from digitalkin.modules.tool_error import ToolError

            # Redacted: the error of a pipeline quotes the refused command, the write included.
            logger.warning(
                "Unconfirmed %s write %s not stored in Redis: %s", service, key, ToolError.redact_exception(error)
            )
            return False
        logger.debug("Unconfirmed %s write %s kept in outbox:%s", service, key, service)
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
            logger.warning(
                "Confirmed %s write %s not removed from outbox:%s: %s", service, key, service, DebugValue.visible(error)
            )

    async def bury(self, service: str, key: str, entry: str, reason: str) -> None:
        """Move a write that is never sent again (refused, or unreadable) to the dead letters, with the reason.

        The strategy that gives the write up logs it, with what the write was: only a failed move is an event here.

        Args:
            service: The service the write went to.
            key: The write's idempotency key.
            entry: The write, serialized by its strategy.
            reason: The refusal, or why the entry cannot be read.
        """
        pipe = self._redis.pipeline()
        pipe.hdel(f"outbox:{service}", key)
        pipe.hset(f"outbox:dead:{service}", key, json.dumps({"entry": entry, "reason": reason, "at": time.time()}))
        pipe.expire(f"outbox:dead:{service}", self._ttl)
        try:
            await pipe.execute()
        except RedisError as error:
            # Not at the top: digitalkin.modules imports the services.
            from digitalkin.modules.tool_error import ToolError

            logger.warning(
                "Abandoned %s write %s not moved to outbox:dead:%s, it may be sent again at the next start: %s",
                service,
                key,
                service,
                ToolError.redact_exception(error),
            )
            return
        logger.debug("The %s write %s will not be sent again, kept in outbox:dead:%s", service, key, service)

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
            logger.warning(
                "Unconfirmed %s writes not read from outbox:%s: %s", service, service, DebugValue.visible(error)
            )
            return {}
        return {key.decode(): entry.decode() for key, entry in stored.items()}
