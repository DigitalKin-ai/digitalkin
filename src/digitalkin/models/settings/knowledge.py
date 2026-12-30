"""Knowledge-scope runtime settings."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class KnowledgeSettings(BaseSettings):
    """Knowledge client runtime configuration."""

    model_config = SettingsConfigDict(env_prefix="DIGITALKIN_KNOWLEDGE_", case_sensitive=False)

    search_timeout_s: float = Field(
        default=10.0,
        gt=0,
        description="Deadline of a knowledge search, retries included (shorter than the global gRPC default).",
    )
    tools_timeout_s: float = Field(
        default=10.0,
        gt=0,
        description=(
            "Deadline for reading a connection's stored tools, retries included. Short: it is read before every run"
            " that restores the connection, and calls no MCP server."
        ),
    )
    call_timeout_s: float = Field(
        default=90.0,
        gt=0,
        description=(
            "Deadline for calling a connection's tool, sent once. Longer than the back's own 60 s"
            " on it, so the back's answer, even a refusal, arrives before this deadline does."
        ),
    )
    default_limit: int = Field(
        default=10,
        ge=1,
        description="Documents returned when a caller asks for no particular number.",
    )


@lru_cache(maxsize=1)
def get_knowledge_settings() -> KnowledgeSettings:
    """Process-wide ``KnowledgeSettings`` singleton.

    Tests must call ``get_knowledge_settings.cache_clear()`` after mutating env.

    Returns:
        The shared ``KnowledgeSettings`` instance.
    """
    return KnowledgeSettings()
