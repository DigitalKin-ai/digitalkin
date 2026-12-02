"""Gateway settings — stream management, backpressure, queues, reaper."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class GatewayStreamSettings(BaseSettings):
    """Redis Stream configuration for gateway data flow."""

    model_config = SettingsConfigDict(env_prefix="DIGITALKIN_GATEWAY_STREAM_", case_sensitive=False)

    redis_stream_ttl: int = Field(
        default=360,
        description=(
            "Stream and idem claim TTL (s) after EOS; >= reconnect window so a completed stream survives a reboot"
        ),
    )
    redis_stream_initial_ttl: int = Field(
        default=600,
        description="Sliding stream TTL (s) before EOS, re-armed on every output; also the cancel tombstone TTL",
    )
    redis_stream_maxlen: int = Field(default=1000, gt=0, description="Approximate max entries before trimming")
    stream_read_block_ms: int = Field(
        default=50,
        description="XREAD block timeout in milliseconds; > 0 (0 blocks indefinitely) and below the socket timeout",
    )
    read_idle_timeout_s: float = Field(
        default=300.0,
        description=(
            "Max seconds a consumer's Stream read waits with no new entry before giving up. "
            "Backstops a producer that died without writing an EOS marker (module crash or "
            "cancellation) so the consumer's RPC can't hang forever."
        ),
    )


class GatewayM2MSettings(BaseSettings):
    """Resilience settings for in-module M2M outbound calls.

    Wraps every ``GrpcCommunication.call_module`` invocation with a
    TTL'd registry entry, a per-target circuit breaker, a process-wide
    concurrency cap, per-call deadlines and a resume window for a cut
    dial-back. All fields are env-overridable under the ``DIGITALKIN_M2M_`` prefix.
    """

    model_config = SettingsConfigDict(env_prefix="DIGITALKIN_M2M_", case_sensitive=False)

    call_ttl_s: float = Field(
        default=300.0,
        description=(
            "Maximum time an outbound call may go with no reader: the lease is renewed every time the caller "
            "consumes an item (heartbeats included), so a live call is never reaped whatever its duration. A "
            "periodic sweeper drops the entry once the lease lapsed and ends the call; the target is cancelled "
            "only when the caller reads that end."
        ),
    )
    call_sweeper_interval_s: float = Field(
        default=30.0,
        description="How often the TTL sweeper scans the outbound registry.",
    )
    call_timeout_s: float = Field(
        default=120.0,
        description=(
            "Per-output deadline on the queue. Trips on producers that go silent without emitting stream.end."
        ),
    )
    call_resume_grace_s: float = Field(
        default=10.0,
        ge=0,
        description=(
            "How long a call whose dial-back was cut before stream.end waits for the target's stream.resume "
            "re-dial: 2 x the target's DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S (5 s). Without a "
            "re-dial the call fails and the target task is cancelled. Keep below call_timeout_s."
        ),
    )
    call_max_concurrent: int = Field(
        default=200,
        gt=0,
        description="Process-local ceiling on in-flight outbound calls.",
    )
    call_acquire_timeout_s: float = Field(
        default=30.0,
        description="How long call_module blocks on the concurrency semaphore before raising.",
    )
    call_breaker_fail_max: int = Field(
        default=5,
        description="Consecutive failures (per target host:port) before the per-target circuit breaker opens; > 0.",
    )
    call_breaker_reset_timeout_s: float = Field(
        default=30.0,
        description="How long a breaker stays open before a half-open probe; > 0.",
    )
    call_cancel_signal_timeout_s: float = Field(
        default=2.0,
        description="Best-effort SendSignal(CANCEL) deadline when call_module is cancelled.",
    )
    call_associate_timeout_s: float = Field(
        default=5.0,
        description="Per-call deadline on the backend AssociateTask mint (bounded, not the 30s default).",
    )
    call_queue_maxsize: int = Field(
        default=1024,
        gt=0,
        description="Per-call output queue ceiling.",
    )


class GatewayQueueSettings(BaseSettings):
    """TTL of the per-setup tool cache."""

    model_config = SettingsConfigDict(env_prefix="DIGITALKIN_GATEWAY_QUEUE_", case_sensitive=False)

    toolkit_cache_ttl_s: float = Field(
        default=600.0,
        description=(
            "TTL for the per-setup tool cache "
            "(``ModuleServicer._tool_cache_by_setup``). Entries older than "
            "this are recomputed on next lookup. A ``TOOLS`` SendSignal "
            "invalidation flushes the setup's entry regardless of TTL."
        ),
    )


class GatewayDialReconnectSettings(BaseSettings):
    """Server-side dial-back auto-reconnect window and backoff."""

    model_config = SettingsConfigDict(env_prefix="DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_", case_sensitive=False)

    window_s: float = Field(
        default=300.0,
        description=(
            "Total time, measured from the first detected disconnect of an outage, that the gateway keeps "
            "re-dialing a dead consumer so a client that lost internet or rebooted can re-attach "
            "and resume from its cursor. A consumer that answers a re-dial ends the outage: its next "
            "cut gets a whole window. Keep <= the post-EOS stream TTL."
        ),
    )
    backoff_base_s: float = Field(
        default=3.0, description="Lower bound of the re-dial delay, drawn uniformly up to backoff_max_s."
    )
    backoff_max_s: float = Field(
        default=5.0, description="Upper bound of the re-dial delay; the window's remaining time caps it."
    )


class GatewaySettings(BaseSettings):
    """Top-level gateway configuration."""

    model_config = SettingsConfigDict(env_prefix="DIGITALKIN_GATEWAY_", case_sensitive=False)

    max_streams: int = Field(default=20000, gt=0, description="Max concurrent gateway sessions (per instance)")
    dial_back_idle_timeout_s: float = Field(
        default=300.0,
        description=(
            "Idle timeout on the gateway → consumer Stream BiDi. Resets on every "
            "outbound chunk; fires only when no module output flows for this many "
            "seconds. Replaces the former absolute `dial_back_bidi_timeout_s`."
        ),
    )
    dial_back_max_lifetime_s: float = Field(
        default=3600.0,
        description=(
            "Absolute safety ceiling on a single dial-back BiDi. Applied as the "
            "gRPC RPC deadline; guards against runaway streams even if the idle "
            "timeout keeps resetting."
        ),
    )
    dial_back_handshake_timeout_s: float = Field(
        default=30.0,
        gt=0,
        description=(
            "Max seconds the gateway waits for the consumer's first reply on a dial-back BiDi. A fresh dial "
            "that gets none fails as DIAL_BACK_NO_QUERY and releases its claim; a resume that gets none is "
            "cut and re-dialed (see dial_back_silent_resume_redials)."
        ),
    )
    dial_back_silent_resume_redials: int = Field(
        default=1,
        ge=0,
        description=(
            "Consecutive resumes left unanswered for dial_back_handshake_timeout_s that are cut and re-dialed "
            "before the next unanswered one delivers the stream from its start. The Horizon backend is silent "
            "when it stored no event (a replay from the start is right) but also when its init failed or "
            "outlasted the timeout (a replay would duplicate what it holds): a re-dial lets it answer its "
            "cursor. 0 delivers from the start at the first silence."
        ),
    )
    dial_back_close_grace_s: float = Field(
        default=2.0,
        description=(
            "Grace period after the gateway emits the terminal stream.end on the "
            "dial-back BiDi before forcibly closing the inbound side. Guards "
            "against a consumer that ignores stream.end and would otherwise hold "
            "the BiDi open up to dial_back_max_lifetime_s."
        ),
    )

    stream: GatewayStreamSettings = Field(default_factory=GatewayStreamSettings)
    queue: GatewayQueueSettings = Field(default_factory=GatewayQueueSettings)
    m2m: GatewayM2MSettings = Field(default_factory=GatewayM2MSettings)
    dial_reconnect: GatewayDialReconnectSettings = Field(default_factory=GatewayDialReconnectSettings)


@lru_cache(maxsize=1)
def get_gateway_settings() -> GatewaySettings:
    """Process-wide ``GatewaySettings`` singleton.

    Nested settings accessed via composition: ``.stream``, ``.queue``, ``.m2m``.
    Tests must call ``get_gateway_settings.cache_clear()`` after mutating env.

    Returns:
        The shared ``GatewaySettings`` instance.
    """
    return GatewaySettings()
