"""Redis connection and pool settings."""

from functools import lru_cache

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class RedisPoolSettings(BaseSettings):
    """Redis connection pool configuration."""

    model_config = SettingsConfigDict(env_prefix="DIGITALKIN_REDIS_", case_sensitive=False)

    url: SecretStr = Field(
        default=SecretStr("redis://localhost:6379/0"),
        description="Redis connection URL. The gateway needs it for stream persistence.",
        json_schema_extra={"env_required": True},
    )
    pool_size: int = Field(
        default=2000,
        gt=0,
        description="Connections of one Redis client, halved between its two pools; a module server runs two clients",
    )
    pool_size_default: int = Field(default=0, description="Non-blocking pool size (0 = pool_size // 2)")
    pool_size_blocking: int = Field(default=0, description="Blocking pool size for XREAD (0 = pool_size // 2)")
    health_check_timeout: float = Field(
        default=5.0, description="Max seconds to wait for the PING at gateway start; a failed PING refuses to start."
    )
    health_check_interval: int = Field(
        default=15,
        description="Seconds between connection-level PINGs; 0 disables. Catches silently-dead sockets.",
    )
    socket_timeout: float = Field(
        default=15.0,
        gt=0,
        description=(
            "Per-command read timeout, enforced by a client-side timer — keep it above the XREAD "
            "block time and any tolerable event-loop stall."
        ),
    )
    blocking_read_retries: int = Field(
        default=3,
        ge=0,
        description="Retries on the XREAD pool (idempotent). The XADD pool stays at 0 to avoid duplicate frames.",
    )

    def get_default_pool_size(self) -> int:
        """Non-blocking pool size, defaults to half of total.

        Returns:
            Pool size for non-blocking commands.
        """
        return self.pool_size_default or self.pool_size // 2

    def get_blocking_pool_size(self) -> int:
        """Blocking pool size for XREAD, defaults to half of total.

        Returns:
            Pool size for blocking commands.
        """
        return self.pool_size_blocking or self.pool_size // 2


class RedisSignalSettings(BaseSettings):
    """Redis signal delivery configuration."""

    model_config = SettingsConfigDict(env_prefix="DIGITALKIN_SIGNAL_", case_sensitive=False)

    max_tasks: int = Field(
        default=10000, gt=0, description="Max tasks registered with the signal listener; one more raises RuntimeError"
    )


class RedisSettings(BaseSettings):
    """Top-level Redis configuration."""

    model_config = SettingsConfigDict(env_prefix="DIGITALKIN_REDIS_", case_sensitive=False)

    pool: RedisPoolSettings = Field(default_factory=RedisPoolSettings)
    signal: RedisSignalSettings = Field(default_factory=RedisSignalSettings)
    idem_ttl: int = Field(
        default=3600,
        description="Idempotency claim TTL in seconds, re-armed on every output; at EOS the post-EOS stream TTL",
    )
    outbox_ttl: int = Field(
        default=604800,
        gt=0,
        description="Seconds the outbox keeps an unconfirmed write (outbox:{service}) or a refused one "
        "(outbox:dead:{service}), from its last write",
    )


@lru_cache(maxsize=1)
def get_redis_settings() -> RedisSettings:
    """Process-wide ``RedisSettings`` singleton.

    Nested settings are accessed via composition: ``get_redis_settings().pool``
    and ``.signal``. Tests must call ``get_redis_settings.cache_clear()`` after
    mutating env.

    Returns:
        The shared ``RedisSettings`` instance.
    """
    return RedisSettings()
