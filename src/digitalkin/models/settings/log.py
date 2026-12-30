"""Logging configuration settings."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class LoggingSettings(BaseSettings):
    """Logging configuration for the digitalkin logger.

    Env prefix ``DIGITALKIN_LOG_``; ``railway_service_name`` reads the
    unprefixed ``RAILWAY_SERVICE_NAME`` injected by the Railway platform.
    """

    model_config = SettingsConfigDict(env_prefix="DIGITALKIN_LOG_", case_sensitive=False)

    level: str = Field(
        default="INFO", description="Console log level for the digitalkin logger; an unknown name falls back to INFO."
    )
    file_level: str = Field(
        default="DEBUG", description="Log level for the rotating file handler; an unknown name falls back to DEBUG."
    )
    dir: str = Field(
        default="",
        description="Directory for rotating file logs (10 MB x 5 backups). Empty or missing disables file logging.",
    )
    file: str = Field(
        default="", description="Log file path, read only when dir is set. Empty derives '<dir>/<logger name>.log'."
    )
    railway_service_name: str | None = Field(
        default=None,
        validation_alias="RAILWAY_SERVICE_NAME",
        description="Railway platform service name. Presence flags a production environment.",
    )


@lru_cache(maxsize=1)
def get_logging_settings() -> LoggingSettings:
    """Process-wide ``LoggingSettings`` singleton.

    Tests must call ``get_logging_settings.cache_clear()`` after mutating env.

    Returns:
        The shared ``LoggingSettings`` instance.
    """
    return LoggingSettings()
