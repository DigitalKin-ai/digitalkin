"""Logging configuration settings."""

import logging
from enum import StrEnum
from functools import lru_cache
from typing import overload

from pydantic import Field, PrivateAttr
from pydantic_settings import BaseSettings, SettingsConfigDict


class LogFormat(StrEnum):
    """Output format of the console log."""

    AUTO = "auto"
    JSON = "json"
    TEXT = "text"


class LoggingSettings(BaseSettings):
    """Logging configuration of the SDK, the modules and the libraries. Env prefix ``DIGITALKIN_LOG_``."""

    model_config = SettingsConfigDict(env_prefix="DIGITALKIN_LOG_", case_sensitive=False)

    level: str = Field(
        default="INFO",
        description="Console log level for SDK records; an unknown name falls back to INFO. "
        "DEBUG prints the content of the runs: not for production.",
    )
    module_level: str | None = Field(
        default=None,
        description="Console log level for module records; unset keeps the module's own level, else the SDK level.",
    )
    libs_level: str | None = Field(
        default=None,
        description="Console log level for third-party libraries, WARNING when unset. "
        "DEBUG can print full requests, prompts included: local use only.",
    )
    format: str = Field(
        default="auto",
        description="Log format: auto, json or text; auto is text on a terminal and json otherwise.",
    )
    file_level: str | None = Field(
        default=None,
        description="Log level of SDK and module records in the log file; unset or unknown, the file holds what the "
        "console shows. DEBUG writes the content of the runs: not for production.",
    )
    dir: str = Field(
        default="",
        description="Directory for rotating file logs (10 MB x 5 backups). Empty or missing disables file logging.",
    )
    file: str = Field(
        default="", description="Log file path, read only when dir is set. Empty derives '<dir>/<logger name>.log'."
    )

    _problems: list[str] = PrivateAttr(default_factory=list)

    @property
    def problems(self) -> list[str]:
        """Unknown names met while resolving, one message each."""
        return self._problems

    @overload
    def resolve_level(self, field: str, value: str | None, default: int) -> int: ...

    @overload
    def resolve_level(self, field: str, value: str | None, default: None) -> int | None: ...

    def resolve_level(self, field: str, value: str | None, default: int | None) -> int | None:
        """Turn a level name into its number, ignoring case.

        Args:
            field: Settings field the value comes from, used to name the variable.
            value: Level name; None or empty means unset.
            default: Level used when the value is unset or unknown; None when the caller has its own fallback.

        Returns:
            The logging level, or ``default``.
        """
        if not value:
            return default
        level = logging.getLevelNamesMapping().get(value.upper())
        # NOTSET (0) would make loggers inherit the root's WARNING and silently hide info.
        if not level:
            fallback = "ignored" if default is None else f"using {logging.getLevelName(default)}"
            self._problems.append(f"DIGITALKIN_LOG_{field.upper()}='{value}' is unknown, {fallback}")
            return default
        return level

    def resolve_format(self) -> LogFormat:
        """Turn ``format`` into its enum, ignoring case.

        Returns:
            The log format, ``AUTO`` when unset or unknown.
        """
        if not self.format:
            return LogFormat.AUTO
        try:
            return LogFormat(self.format.lower())
        except ValueError:
            self._problems.append(f"DIGITALKIN_LOG_FORMAT='{self.format}' is unknown, using {LogFormat.AUTO}")
            return LogFormat.AUTO


@lru_cache(maxsize=1)
def get_logging_settings() -> LoggingSettings:
    """Process-wide ``LoggingSettings`` singleton.

    Tests must call ``get_logging_settings.cache_clear()`` after mutating env.

    Returns:
        The shared ``LoggingSettings`` instance.
    """
    return LoggingSettings()
